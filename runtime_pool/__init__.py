"""runtime_pool — 按需加载应用的运行池模拟器。

核心设计：
- state.py    实例状态机 + 唯一就绪谓词（队列 / 复用 / 缩容三方共用）
- model.py    App、Instance、Request、BgJob、Metrics、Config
- engine.py   离散事件引擎：调度、冷启动、阶段边界暂停、回收中止
- policies.py 回收策略：idle-timeout（纯空闲时长）vs hotspot-guard（保护近期热点）
- workload.py 混合负载生成（Zipf 热点的前台调用 + 分阶段后台任务）
- replay.py   同一份 trace 在不同策略下回放，产出对照指标
"""

from .state import InstanceState, is_ready, is_resumable
from .model import App, Instance, Request, BgJob, Metrics, Config
from .engine import Engine
from .policies import IdleTimeoutPolicy, HotspotGuardPolicy
from .workload import generate_trace, save_trace, load_trace
from .replay import run_trace

__all__ = [
    "InstanceState", "is_ready", "is_resumable",
    "App", "Instance", "Request", "BgJob", "Metrics", "Config",
    "Engine",
    "IdleTimeoutPolicy", "HotspotGuardPolicy",
    "generate_trace", "save_trace", "load_trace", "run_trace",
]
