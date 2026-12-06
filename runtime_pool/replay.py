"""回放器：把同一份 trace 灌进指定回收策略的引擎，返回指标。"""

from __future__ import annotations

from .engine import Engine
from .model import App, BgJob, Config, Metrics, Request


def run_trace(trace: dict, policy, capacity_mb: float,
              cfg: Config | None = None) -> Metrics:
    cfg = cfg or Config()
    apps = {name: App(name=name, **spec) for name, spec in trace["apps"].items()}
    eng = Engine(apps, capacity_mb, policy, cfg)

    rid = jid = 0
    for ev in trace["events"]:
        if ev["kind"] == "fg":
            req = Request(
                rid=rid, app=ev["app"], t_arrival=ev["t"],
                deadline=ev["t"] + ev.get("cap", cfg.fg_latency_cap),
                service_s=ev["service"],
            )
            rid += 1
            eng.emit(ev["t"], "fg_arrival", req=req)
        elif ev["kind"] == "bg":
            job = BgJob(jid=jid, app=ev["app"], phases=list(ev["phases"]),
                        t_submit=ev["t"])
            jid += 1
            eng.emit(ev["t"], "bg_submit", job=job)
        else:
            raise ValueError(f"未知事件类型: {ev['kind']}")

    eng.run(trace["duration"])
    # 收尾：不再计入内存面积，只把在途前台请求跑到终态（完成或超时）
    eng.run(trace["duration"] + 30.0, account_memory=False)
    return eng.m
