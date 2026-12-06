#!/usr/bin/env python3
"""对照实验入口：同一份混合负载 trace，两种回收策略 × 两种内存水位回放对比。

用法：
    python3 run_replay.py                      # 生成默认 trace 并跑 2x2 对照
    python3 run_replay.py --seed 42            # 换个负载种子
    python3 run_replay.py --capacities 1200 2400   # 自定义内存水位
    python3 run_replay.py --idle-s 8 --protect-s 20   # 调整策略参数
"""

from __future__ import annotations

import argparse
import json
import os

from runtime_pool import (Config, HotspotGuardPolicy, IdleTimeoutPolicy,
                          generate_trace, load_trace, run_trace, save_trace)

HERE = os.path.dirname(__file__)
TRACE_PATH = os.path.join(HERE, "trace.json")
RESULTS_PATH = os.path.join(HERE, "results.json")

ROWS = [
    ("前台到达 / 完成",        lambda s: f"{s['fg_arrived']} / {s['fg_completed']}"),
    ("前台超时",               lambda s: f"{s['fg_timeouts']}  ({s['fg_timeout_rate']:.1%})"),
    ("  其中排队超时 / 运行超时", lambda s: f"{s['fg_to_queued']} / {s['fg_to_running']}"),
    ("前台排队等待 p50 / p95", lambda s: f"{s['fg_wait_p50']:.3f}s / {s['fg_wait_p95']:.3f}s"),
    ("冷启动次数",             lambda s: str(s["cold_starts"])),
    ("后台任务完成",           lambda s: f"{s['bg_jobs_done']} / {s['bg_jobs_total']}"),
    ("后台阶段进度",           lambda s: f"{s['bg_phase_progress']:.1%}"),
    ("后台被打断次数",         lambda s: str(s["bg_preempted"])),
    ("回收 启动/完成/中止",    lambda s: f"{s['reclaims_started']} / {s['reclaims_done']} / {s['reclaims_aborted']}"),
    ("误回收实例数",           lambda s: str(s["wrong_reclaims"])),
    ("平均占用内存",           lambda s: f"{s['avg_mem_mb']:.0f} MB"),
    ("平均空闲挂起内存",       lambda s: f"{s['avg_held_mb']:.0f} MB"),
]


def print_table(title: str, summaries: dict) -> None:
    width = 16
    print(f"\n== {title} ==")
    print(f"{'指标':<22}" + "".join(f"{name:>{width}}" for name in summaries))
    print("-" * (22 + width * len(summaries)))
    for label, fmt in ROWS:
        print(f"{label:<22}" + "".join(f"{fmt(s):>{width}}" for s in summaries.values()))


def main() -> None:
    ap = argparse.ArgumentParser(description="运行池回收策略对照回放")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--duration", type=float, default=600.0)
    ap.add_argument("--capacities", type=float, nargs="+", default=[1500.0, 3000.0],
                    help="内存水位（MB），每个水位跑一轮对照")
    ap.add_argument("--idle-s", type=float, default=10.0, help="idle-timeout 策略的空闲阈值")
    ap.add_argument("--protect-s", type=float, default=15.0, help="hotspot-guard 的热点保护窗口")
    ap.add_argument("--trace", default=TRACE_PATH, help="trace 文件路径（不存在则生成）")
    args = ap.parse_args()

    if os.path.exists(args.trace):
        trace = load_trace(args.trace)
        print(f"回放已有 trace: {args.trace}")
    else:
        trace = generate_trace(seed=args.seed, duration=args.duration)
        save_trace(trace, args.trace)
        print(f"生成新 trace: {args.trace}")

    n_fg = sum(1 for e in trace["events"] if e["kind"] == "fg")
    n_bg = sum(1 for e in trace["events"] if e["kind"] == "bg")
    total_mem = sum(a["memory_mb"] for a in trace["apps"].values())
    print(f"负载: {len(trace['apps'])} 个应用(全驻留需 {total_mem:.0f} MB), "
          f"{n_fg} 次前台调用, {n_bg} 个后台任务, 时长 {trace['duration']:.0f}s")

    cfg = Config()
    all_results = {}
    for cap in args.capacities:
        policies = [
            IdleTimeoutPolicy(idle_s=args.idle_s),
            HotspotGuardPolicy(protect_s=args.protect_s),
        ]
        summaries = {}
        for pol in policies:
            m = run_trace(trace, pol, capacity_mb=cap, cfg=cfg)
            summaries[pol.name] = m.summary(trace["duration"])
        print_table(f"内存上限 {cap:.0f} MB", summaries)
        all_results[f"capacity_{cap:.0f}"] = summaries

    with open(RESULTS_PATH, "w", encoding="utf-8") as f:
        json.dump({"capacities_mb": args.capacities,
                   "policies": {"idle-timeout": {"idle_s": args.idle_s},
                                "hotspot-guard": {"protect_s": args.protect_s}},
                   "results": all_results}, f, ensure_ascii=False, indent=2)
    print(f"\n明细已写入 {RESULTS_PATH}")


if __name__ == "__main__":
    main()
