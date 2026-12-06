"""回收（缩容）策略。

两个对照实现：

1. IdleTimeoutPolicy —— 基线：单纯按空闲时长释放。
   实例进入 IDLE 即启动定时器，空闲满 idle_s 就回收，不看热度、不看压力。

2. HotspotGuardPolicy —— 保护近期热点：
   - 周期 tick 维持空闲水位：只回收"protect_s 内没被用过"的最冷实例，
     给突如其来的冷启动预留内存（否则热点占满内存，冷应用排队到超时）；
   - 压力回收顺序：未受保护（冷→热）→ 受保护（冷→热）→ 后台阶段边界停；
   - 保护是偏好不是硬保证：有真实排队需求时，受保护实例也可能被动用，
     但永远排在未受保护的之后。
"""

from __future__ import annotations

from .state import InstanceState, is_ready


class IdleTimeoutPolicy:
    name = "idle-timeout"

    def __init__(self, idle_s: float = 10.0):
        self.idle_s = idle_s

    def on_idle(self, eng, inst) -> None:
        """实例转入 IDLE：安排空闲到期事件（idle_since 作令牌防串代）。"""
        eng.emit(inst.idle_since + self.idle_s, "idle_expiry",
                 iid=inst.iid, token=inst.idle_since)

    def on_idle_expiry(self, eng, inst, token) -> None:
        # 令牌与状态双重校验：期间被复用过则 inst.idle_since 已变
        if inst.state is InstanceState.IDLE and inst.idle_since == token:
            eng._begin_reclaim(inst)

    def on_tick(self, eng) -> None:
        pass  # 无周期评估：回收完全由每实例的空闲定时器驱动

    def select_victims(self, eng, needed_mb: float):
        """压力兜底：按空闲最久优先（仍只选 is_ready，与缩容决策一致）。"""
        idles = sorted(
            (i for i in eng.instances.values() if is_ready(i)),
            key=lambda i: i.idle_since,
        )
        victims, freed = [], 0.0
        for inst in idles:
            if freed >= needed_mb:
                break
            victims.append(inst)
            freed += eng.apps[inst.app].memory_mb
        return victims

    def select_bg_victim(self, eng, exclude_app: str | None = None):
        """最后手段：让空闲最久应用上的后台任务在阶段边界停下。"""
        busy_bg = [i for i in eng.instances.values()
                   if i.state is InstanceState.BUSY_BG
                   and not i.reclaim_after_phase
                   and i.app != exclude_app]
        if not busy_bg:
            return None
        return min(busy_bg, key=lambda i: i.last_used)


class HotspotGuardPolicy:
    name = "hotspot-guard"
    tick_interval = 2.0          # 周期缩容评估间隔

    def __init__(self, protect_s: float = 15.0, half_life: float = 60.0,
                 headroom_frac: float = 0.15):
        self.protect_s = protect_s        # 近期热点保护窗口
        self.half_life = half_life        # 热度衰减半衰期
        self.headroom_frac = headroom_frac  # 空闲水位目标（占容量比例）

    def on_idle(self, eng, inst) -> None:
        pass  # 不设定时器：回收由水位 tick 与内存压力驱动

    def on_idle_expiry(self, eng, inst, token) -> None:
        pass  # 从不安排该事件，防御性空实现

    # -- 内部 --------------------------------------------------------------

    def _cold_first(self, eng, insts):
        now = eng.now
        return sorted(insts,
                      key=lambda i: (i.heat_at(now, self.half_life), i.last_used))

    def _unprotected(self, eng):
        now = eng.now
        return [i for i in eng.instances.values()
                if is_ready(i) and now - i.last_used > self.protect_s]

    # -- 策略钩子 ------------------------------------------------------------

    def on_tick(self, eng) -> None:
        """维持空闲水位：把未受保护的最冷实例放掉，直到空闲（含回收在途）达标。"""
        headroom = self.headroom_frac * eng.capacity_mb
        for inst in self._cold_first(eng, self._unprotected(eng)):
            if eng.free_mem_pending() >= headroom:
                break
            eng._begin_reclaim(inst)

    def select_victims(self, eng, needed_mb: float):
        """压力驱动：先未受保护，万不得已才动受保护的（都按冷→热）。"""
        now = eng.now
        ordered = self._cold_first(eng, self._unprotected(eng))
        ordered += self._cold_first(
            eng, [i for i in eng.instances.values()
                  if is_ready(i) and now - i.last_used <= self.protect_s])
        victims, freed = [], 0.0
        for inst in ordered:
            if freed >= needed_mb:
                break
            victims.append(inst)
            freed += eng.apps[inst.app].memory_mb
        return victims

    def select_bg_victim(self, eng, exclude_app: str | None = None):
        """最后手段：打断热度最低的后台任务（阶段边界停，不硬杀）。"""
        now = eng.now
        busy_bg = [i for i in eng.instances.values()
                   if i.state is InstanceState.BUSY_BG
                   and not i.reclaim_after_phase
                   and i.app != exclude_app]
        if not busy_bg:
            return None
        return min(busy_bg, key=lambda i: i.heat_at(now, self.half_life))
