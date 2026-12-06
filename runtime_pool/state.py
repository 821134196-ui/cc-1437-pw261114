"""实例状态机与唯一就绪谓词。

设计约束（对应需求"队列、实例复用和缩容决策使用一致的就绪状态"）：
整个系统只有一个就绪定义 —— is_ready()。三条决策路径都必须经它过滤：

  1. 队列派发   Engine._drain()        —— 只把请求派给 is_ready 的实例
  2. 实例复用   Engine._find_ready()   —— 只在 is_ready 的实例里挑复用对象
  3. 缩容决策   Policy.select_victims() —— 只从 is_ready 的实例里挑回收对象

引擎在 _dispatch_* / _begin_reclaim 入口用 assert 强制该不变量，
防止任何一条路径绕过状态机私下认定"就绪"。
"""

from __future__ import annotations

from enum import Enum, auto


class InstanceState(Enum):
    STARTING = auto()    # 冷启动中：应用进程正在加载，不可派活、不可回收
    IDLE = auto()        # 就绪空闲：进程常驻、占内存，唯一"就绪"态
    BUSY_FG = auto()     # 正在服务前台调用
    BUSY_BG = auto()     # 正在跑后台任务的某个阶段
    RECLAIMING = auto()  # 回收进行中：内存尚未释放，窗口期内可中止
    GONE = auto()        # 已回收：内存已释放


def is_ready(inst) -> bool:
    """唯一就绪谓词：可立即接活（= 可被派发 = 可被复用 = 可被缩容选中）。"""
    return inst.state is InstanceState.IDLE


def is_resumable(inst, now: float) -> bool:
    """回收到一半是否还能救回来：处于 RECLAIMING 且未过不可返回点。"""
    return (
        inst.state is InstanceState.RECLAIMING
        and inst.abortable_until is not None
        and now < inst.abortable_until
    )
