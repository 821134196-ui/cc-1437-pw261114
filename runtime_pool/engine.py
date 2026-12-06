"""离散事件引擎：运行池的调度、冷启动、阶段边界暂停与回收。

事件流：
  fg_arrival      前台调用到达（有 deadline）
  fg_deadline     前台调用超时点
  fg_complete     前台调用完成
  bg_submit       后台任务提交
  phase_complete  后台任务一个阶段完成（阶段边界：可让出/可被回收）
  load_complete   冷启动完成
  reclaim_complete 回收完成（内存此刻才释放）
  idle_expiry     空闲到期（仅 idle-timeout 策略使用）

关键行为：
  - 回收到一半来前台请求：未过不可返回点则中止回收、原实例直接复用；
  - 前台排队且同应用实例在跑后台：后台在下一阶段边界让出；
  - 内存不足且无可回收空闲实例：挑一个后台实例在阶段边界停下并回收；
  - 回收完成后 wrong_reclaim_window 内同应用又来活且无可复用实例 => 误回收。
"""

from __future__ import annotations

import heapq
import itertools
from collections import defaultdict, deque

from .model import App, BgJob, Config, Instance, Metrics, ReclaimRecord, Request
from .state import InstanceState as S
from .state import is_ready, is_resumable


class Engine:
    def __init__(self, apps: dict[str, App], capacity_mb: float,
                 policy, cfg: Config | None = None):
        self.apps = apps
        self.capacity_mb = capacity_mb
        self.policy = policy
        self.cfg = cfg or Config()
        self.m = Metrics()

        self.now = 0.0
        self._eq: list = []                 # (time, seq, kind, payload)
        self._seq = itertools.count()
        self._iids = itertools.count()      # 引擎局部 iid：跨回放确定性
        self.instances: dict[int, Instance] = {}
        self.by_app: dict[str, set[int]] = defaultdict(set)
        self.fg_queue: deque[Request] = deque()
        self.bg_pending: deque[BgJob] = deque()
        self.recent_reclaims: deque[ReclaimRecord] = deque()

        self._mem_used = 0.0            # 仅供调试快照；决策走 used_mem()
        self._last_mem_t = 0.0

        self._handlers = {
            "fg_arrival": self.h_fg_arrival,
            "fg_deadline": self.h_fg_deadline,
            "fg_complete": self.h_fg_complete,
            "bg_submit": self.h_bg_submit,
            "phase_complete": self.h_phase_complete,
            "load_complete": self.h_load_complete,
            "reclaim_complete": self.h_reclaim_complete,
            "idle_expiry": self.h_idle_expiry,
            "scaler_tick": self.h_scaler_tick,
        }

        # 策略若定义 tick_interval，则驱动周期性缩容评估（如维持空闲水位）
        self._tick_interval = getattr(policy, "tick_interval", None)
        if self._tick_interval:
            self.emit(self._tick_interval, "scaler_tick")

    # ---------------------------------------------------------------- 基础

    def emit(self, t: float, kind: str, **payload) -> None:
        heapq.heappush(self._eq, (t, next(self._seq), kind, payload))

    def run(self, until: float, account_memory: bool = True) -> None:
        self._account_mem = account_memory
        while self._eq:
            t, _, kind, payload = self._eq[0]
            if t > until:
                break
            heapq.heappop(self._eq)
            self.now = t
            self._mem_tick()
            self._handlers[kind](**payload)
        self.now = until
        self._mem_tick()

    def _mem_tick(self) -> None:
        """每个事件前结算内存面积。held = IDLE + RECLAIMING（留进程白占内存）。"""
        dt = self.now - self._last_mem_t
        self._last_mem_t = self.now
        if dt <= 0 or not getattr(self, "_account_mem", True):
            return
        used = held = 0.0
        for inst in self.instances.values():
            if inst.state is S.GONE:
                continue
            mb = self.apps[inst.app].memory_mb
            used += mb
            if inst.state in (S.IDLE, S.RECLAIMING):
                held += mb
        self.m.mem_area += used * dt
        self.m.held_area += held * dt
        self._mem_used = used

    def used_mem(self) -> float:
        """实时计算（决策必须看当前值，不能用事件 tick 的缓存）。"""
        return sum(self.apps[i.app].memory_mb for i in self.instances.values()
                   if i.state is not S.GONE)

    def free_mem(self) -> float:
        return self.capacity_mb - self.used_mem()

    def free_mem_pending(self) -> float:
        """空闲内存 + 回收在途（RECLAIMING 即将释放）的内存。"""
        freeing = sum(self.apps[i.app].memory_mb for i in self.instances.values()
                      if i.state is S.RECLAIMING)
        return self.free_mem() + freeing

    # ------------------------------------------------------------ 查找路径
    # 三条路径共用 state.is_ready：队列派发、实例复用、缩容选受害者。

    def _find_ready(self, app: str) -> Instance | None:
        """实例复用：同应用的就绪实例里挑最近使用的（iid 兜底保证确定性）。"""
        cands = [self.instances[i] for i in self.by_app[app]
                 if is_ready(self.instances[i])]
        return max(cands, key=lambda i: (i.last_used, i.iid)) if cands else None

    def _find_resumable(self, app: str) -> Instance | None:
        """回收到一半的可救实例（按 iid 序，确定性）。"""
        for i in sorted(self.by_app[app]):
            inst = self.instances[i]
            if is_resumable(inst, self.now):
                return inst
        return None

    def _select_victims(self, needed_mb: float) -> list[Instance]:
        """缩容决策：策略挑选，引擎强制就绪不变量。"""
        victims = self.policy.select_victims(self, needed_mb)
        for v in victims:
            assert is_ready(v), f"缩容选中了非就绪实例 {v!r}"
        return victims

    # ------------------------------------------------------------ 事件处理

    def h_fg_arrival(self, req: Request) -> None:
        self.m.fg_arrived += 1
        self.emit(req.deadline, "fg_deadline", req=req)
        self.fg_queue.append(req)
        self._drain()

    def h_fg_deadline(self, req: Request) -> None:
        if req.state in ("done", "timeout"):
            return
        if req.state == "queued":
            self.m.fg_to_queued += 1
        else:
            self.m.fg_to_running += 1
        req.state = "timeout"
        self.m.fg_timeouts += 1

    def h_bg_submit(self, job: BgJob) -> None:
        self.m.bg_jobs_total += 1
        self.m.bg_phases_total += len(job.phases)
        self.bg_pending.append(job)
        self._drain()

    def h_fg_complete(self, iid: int, gen: int) -> None:
        inst = self.instances.get(iid)
        if inst is None or gen != inst.generation:
            return
        req = inst.busy_with
        req.t_end = self.now
        if req.state != "timeout":      # 超时已记账，完成不再计成功
            req.state = "done"
            self.m.fg_completed += 1
        inst.busy_with = None
        self._to_idle(inst)
        self._drain()

    def h_phase_complete(self, iid: int, gen: int) -> None:
        inst = self.instances.get(iid)
        if inst is None or gen != inst.generation or inst.state is not S.BUSY_BG:
            return
        job: BgJob = inst.busy_with
        job.done_phases += 1
        self.m.bg_phases_done += 1

        if job.complete:
            job.t_finish = self.now
            self.m.bg_jobs_done += 1
            inst.busy_with = None
            self._to_idle(inst)
        elif inst.reclaim_after_phase:
            # 内存压力：阶段边界停下后台任务，实例进入回收
            inst.reclaim_after_phase = False
            inst.busy_with = None
            self.bg_pending.appendleft(job)
            self.m.bg_preempted += 1
            self._to_idle(inst)         # 先回到就绪态（就绪不变量），再回收
            self._begin_reclaim(inst)
            return
        elif inst.yield_requested:
            # 同应用前台在等：阶段边界让出，任务挂起待续
            inst.yield_requested = False
            inst.busy_with = None
            self.bg_pending.appendleft(job)
            self.m.bg_preempted += 1
            self._to_idle(inst)
        else:
            # 继续下一阶段（仍在同一实例上，阶段边界不停）
            self.emit(self.now + job.phases[job.done_phases],
                      "phase_complete", iid=iid, gen=gen)
            return
        self._drain()

    def h_load_complete(self, iid: int, gen: int) -> None:
        inst = self.instances.get(iid)
        if inst is None or gen != inst.generation:
            return
        self._to_idle(inst)
        self._drain()

    def h_reclaim_complete(self, iid: int, gen: int) -> None:
        inst = self.instances.get(iid)
        if inst is None or gen != inst.generation or inst.state is not S.RECLAIMING:
            return
        inst.state = S.GONE
        self.m.reclaims_done += 1
        self.recent_reclaims.append(ReclaimRecord(app=inst.app, t=self.now))
        del self.instances[iid]
        self.by_app[inst.app].discard(iid)
        # 内存刚释放：重试此前因缺内存搁浅的扩容与派发
        self._drain()

    def h_idle_expiry(self, iid: int, token: float) -> None:
        inst = self.instances.get(iid)
        if inst is not None:
            self.policy.on_idle_expiry(self, inst, token)

    def h_scaler_tick(self) -> None:
        self.policy.on_tick(self)
        self.emit(self.now + self._tick_interval, "scaler_tick")

    # ------------------------------------------------------------ 内部动作

    def _to_idle(self, inst: Instance) -> None:
        inst.state = S.IDLE
        inst.idle_since = self.now
        inst.last_used = self.now
        self.policy.on_idle(self, inst)

    def _dispatch_fg(self, inst: Instance, req: Request) -> None:
        assert is_ready(inst), f"派发给非就绪实例 {inst!r}"
        inst.state = S.BUSY_FG
        inst.busy_with = req
        inst.touch(self.now)
        req.state = "running"
        req.t_start = self.now
        self.m.fg_waits.append(self.now - req.t_arrival)
        self.emit(self.now + req.service_s, "fg_complete",
                  iid=inst.iid, gen=inst.generation)

    def _dispatch_bg(self, inst: Instance, job: BgJob) -> None:
        assert is_ready(inst), f"派发给非就绪实例 {inst!r}"
        inst.state = S.BUSY_BG
        inst.busy_with = job
        inst.touch(self.now)
        self.emit(self.now + job.phases[job.done_phases],
                  "phase_complete", iid=inst.iid, gen=inst.generation)

    def _drain(self) -> None:
        """队列派发：前台优先（FCFS），后台填空；都只用 is_ready 的实例。"""
        # 1) 前台：先复用，再救回回收中的实例
        for req in list(self.fg_queue):
            if req.state != "queued":
                self.fg_queue.remove(req)
                continue
            inst = self._find_ready(req.app)
            if inst is None:
                inst = self._find_resumable(req.app)
                if inst is not None:
                    self._abort_reclaim(inst)
            if inst is not None:
                self.fg_queue.remove(req)
                self._dispatch_fg(inst, req)

        # 2) 后台：派给剩余就绪实例；回收到一半的也可救回
        for job in list(self.bg_pending):
            inst = self._find_ready(job.app)
            if inst is None:
                inst = self._find_resumable(job.app)
                if inst is not None:
                    self._abort_reclaim(inst)
            if inst is not None:
                self.bg_pending.remove(job)
                self._dispatch_bg(inst, job)

        # 3) 仍排队的前台：记误回收、扩容、请求后台让出
        stuck = [r for r in self.fg_queue if r.state == "queued"]
        for req in stuck:
            self._blame_recent_reclaim(req.app)
        for app in {r.app for r in stuck}:
            self._expand_for(app, allow_reclaim=True)
            self._request_bg_yield(app)

        # 4) 仍待派的后台：记误回收；只在有空闲内存时扩容（不为后台触发回收）
        for app in {j.app for j in self.bg_pending}:
            self._blame_recent_reclaim(app)
            self._expand_for(app, allow_reclaim=False)

    def _expand_for(self, app: str, allow_reclaim: bool) -> None:
        """为排队需求冷启动新实例；内存不足时先回收（仅前台路径允许）。"""
        a = self.apps[app]
        starting = sum(1 for i in self.by_app[app]
                       if self.instances[i].state is S.STARTING)
        demand = (sum(1 for r in self.fg_queue if r.app == app and r.state == "queued")
                  + sum(1 for j in self.bg_pending if j.app == app))
        while starting < demand:
            if self.free_mem() >= a.memory_mb:
                self._start_instance(app)
                starting += 1
                continue
            if not allow_reclaim:
                return
            victims = self._select_victims(a.memory_mb - self.free_mem())
            if victims:
                for v in victims:
                    self._begin_reclaim(v)
                return              # 回收完成事件会重新触发扩容
            # 最后手段：让别的应用的后台任务在阶段边界停下，腾出实例回收。
            # （同应用的后台实例由 _request_bg_yield 让出，直接复用更优）
            bg = self.policy.select_bg_victim(self, exclude_app=app)
            if bg is not None:
                bg.reclaim_after_phase = True
            return

    def _start_instance(self, app: str) -> Instance:
        a = self.apps[app]
        inst = Instance(app, self.now, iid=next(self._iids))
        self.instances[inst.iid] = inst
        self.by_app[app].add(inst.iid)
        self.m.loads += 1
        self.emit(self.now + a.load_s, "load_complete",
                  iid=inst.iid, gen=inst.generation)
        return inst

    def _begin_reclaim(self, inst: Instance) -> None:
        assert is_ready(inst), f"回收了非就绪实例 {inst!r}"
        a = self.apps[inst.app]
        inst.state = S.RECLAIMING
        inst.generation += 1            # 作废 idle_expiry 等过期事件
        inst.abortable_until = self.now + self.cfg.abort_frac * a.teardown_s
        self.m.reclaims_started += 1
        self.emit(self.now + a.teardown_s, "reclaim_complete",
                  iid=inst.iid, gen=inst.generation)

    def _abort_reclaim(self, inst: Instance) -> None:
        """回收到一半被救回：作废 reclaim_complete，回到就绪。"""
        inst.generation += 1
        inst.abortable_until = None
        inst.state = S.IDLE
        inst.idle_since = self.now
        self.m.reclaims_aborted += 1

    def _request_bg_yield(self, app: str) -> None:
        """同应用后台实例：请在下一阶段边界让出。"""
        for i in sorted(self.by_app[app]):
            inst = self.instances[i]
            if inst.state is S.BUSY_BG:
                inst.yield_requested = True

    def _blame_recent_reclaim(self, app: str) -> None:
        """冷路径上发现窗口期内有同应用回收完成 => 误回收（每次回收只记一次）。"""
        w = self.cfg.wrong_reclaim_window
        while self.recent_reclaims and self.now - self.recent_reclaims[0].t > w:
            self.recent_reclaims.popleft()
        for rec in self.recent_reclaims:
            if rec.app == app and not rec.blamed:
                rec.blamed = True
                self.m.wrong_reclaims += 1
