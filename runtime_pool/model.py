"""数据模型：应用、实例、前台请求、后台任务、指标、配置。"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field

from .state import InstanceState


@dataclass
class App:
    """一个按需加载的应用。"""
    name: str
    memory_mb: float      # 进程常驻内存
    load_s: float         # 冷启动耗时
    teardown_s: float     # 回收耗时（回收到一半 = teardown 进行中）


@dataclass
class Config:
    fg_latency_cap: float = 2.0        # 前台调用延迟上限（秒），超时即失败
    abort_frac: float = 0.6            # 回收进度 < 该比例时可中止回收
    wrong_reclaim_window: float = 30.0  # 回收后该窗口内再次被需要 => 误回收


class Instance:
    """池中的一个应用实例。heat 为衰减热度，供热点保护策略打分。"""

    _ids = itertools.count()

    def __init__(self, app: str, now: float, iid: int | None = None):
        # iid 默认取类级计数器；引擎传入局部计数保证跨回放确定性
        self.iid = iid if iid is not None else next(Instance._ids)
        self.app = app
        self.state = InstanceState.STARTING
        self.created_at = now
        self.last_used = now          # 最近一次开始/结束服务的时刻
        self.idle_since: float | None = None  # 进入 IDLE 的时刻（idle 超时策略的令牌）
        self.heat = 0.0               # 衰减计数器
        self.heat_ts = now
        self.busy_with = None         # 当前服务的 Request 或 BgJob
        self.yield_requested = False      # 有同应用前台排队 => 下一阶段边界让出
        self.reclaim_after_phase = False  # 内存压力 => 下一阶段边界暂停后台并回收
        self.abortable_until: float | None = None  # 回收不可返回点
        self.generation = 0           # 代际令牌，作废过期事件

    def heat_at(self, now: float, half_life: float = 60.0) -> float:
        """惰性衰减的热度值：越久没用越冷。"""
        return self.heat * 0.5 ** ((now - self.heat_ts) / half_life)

    def touch(self, now: float) -> None:
        self.heat = self.heat_at(now) + 1.0
        self.heat_ts = now
        self.last_used = now

    def __repr__(self):  # 调试友好
        return f"<Inst#{self.iid} {self.app} {self.state.name}>"


@dataclass
class Request:
    """前台调用：有延迟上限，超时记失败。"""
    rid: int
    app: str
    t_arrival: float
    deadline: float
    service_s: float
    state: str = "queued"   # queued / running / done / timeout
    t_start: float | None = None
    t_end: float | None = None


@dataclass
class BgJob:
    """后台任务：由若干阶段组成，只能在阶段边界停下（让出或被回收）。"""
    jid: int
    app: str
    phases: list[float]     # 每个阶段的耗时
    t_submit: float
    done_phases: int = 0
    t_finish: float | None = None

    @property
    def complete(self) -> bool:
        return self.done_phases == len(self.phases)

    @property
    def progress(self) -> float:
        return self.done_phases / len(self.phases) if self.phases else 1.0


@dataclass
class ReclaimRecord:
    """一次完成的回收，用于事后判定误回收。"""
    app: str
    t: float
    blamed: bool = False    # 已被记为误回收（同一次回收只记一次）


@dataclass
class Metrics:
    # 前台
    fg_arrived: int = 0
    fg_completed: int = 0
    fg_timeouts: int = 0
    fg_to_queued: int = 0          # 超时发生时还在排队（等不到实例）
    fg_to_running: int = 0         # 超时发生时已在运行（服务太慢）
    fg_waits: list = field(default_factory=list)   # 派发前排队时长
    # 实例生命周期
    loads: int = 0                 # 冷启动次数
    reclaims_started: int = 0
    reclaims_done: int = 0
    reclaims_aborted: int = 0      # 回收到一半被前台请求救回
    wrong_reclaims: int = 0        # 误回收：回收完成后窗口期内又被需要
    bg_preempted: int = 0          # 后台任务在阶段边界被打断次数
    # 后台
    bg_jobs_total: int = 0
    bg_jobs_done: int = 0
    bg_phases_total: int = 0
    bg_phases_done: int = 0
    # 内存（MB·s 面积，最后除以时长得均值）
    mem_area: float = 0.0          # 全部存活实例
    held_area: float = 0.0         # 其中 IDLE + RECLAIMING（留着进程白占内存的部分）

    def summary(self, duration: float) -> dict:
        waits = sorted(self.fg_waits)

        def pct(q: float) -> float:
            if not waits:
                return 0.0
            return waits[min(len(waits) - 1, int(q * len(waits)))]

        return {
            "fg_arrived": self.fg_arrived,
            "fg_completed": self.fg_completed,
            "fg_timeouts": self.fg_timeouts,
            "fg_to_queued": self.fg_to_queued,
            "fg_to_running": self.fg_to_running,
            "fg_timeout_rate": self.fg_timeouts / self.fg_arrived if self.fg_arrived else 0.0,
            "fg_wait_p50": pct(0.50),
            "fg_wait_p95": pct(0.95),
            "cold_starts": self.loads,
            "bg_jobs_done": self.bg_jobs_done,
            "bg_jobs_total": self.bg_jobs_total,
            "bg_phase_progress": self.bg_phases_done / self.bg_phases_total if self.bg_phases_total else 1.0,
            "bg_preempted": self.bg_preempted,
            "reclaims_started": self.reclaims_started,
            "reclaims_done": self.reclaims_done,
            "reclaims_aborted": self.reclaims_aborted,
            "wrong_reclaims": self.wrong_reclaims,
            "avg_mem_mb": self.mem_area / duration if duration else 0.0,
            "avg_held_mb": self.held_area / duration if duration else 0.0,
        }
