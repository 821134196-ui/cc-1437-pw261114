"""混合负载生成：Zipf 热点的前台调用 + 分阶段后台任务。

生成一次、存成 JSON，之后同一份 trace 喂给不同回收策略回放，
保证对照实验的唯一变量是回收策略。
"""

from __future__ import annotations

import json
import random


def generate_trace(seed: int = 7,
                   duration: float = 600.0,
                   n_apps: int = 12,
                   fg_rate: float = 3.0,      # 前台调用总到达率（次/秒）
                   bg_every: float = 18.0,    # 后台任务平均提交间隔（秒）
                   fg_cap: float = 2.0        # 前台延迟上限（秒）
                   ) -> dict:
    rng = random.Random(seed)

    # 应用画像：内存、冷启动、回收耗时
    apps = {}
    for i in range(n_apps):
        apps[f"app{i:02d}"] = {
            "memory_mb": round(rng.uniform(120, 300), 1),
            "load_s": round(rng.uniform(0.8, 2.2), 2),
            "teardown_s": round(rng.uniform(0.3, 0.8), 2),
        }

    # Zipf 热度，随机映射到应用名（热点不是固定的 app00）
    weights = [1.0 / (r + 1) ** 1.15 for r in range(n_apps)]
    names = list(apps)
    rng.shuffle(names)
    wmap = dict(zip(names, weights))

    def pick_app() -> str:
        return rng.choices(names, weights=[wmap[n] for n in names])[0]

    events = []

    # 前台调用：泊松到达，服务时长抖动
    t, rid = 0.0, 0
    while True:
        t += rng.expovariate(fg_rate)
        if t >= duration:
            break
        events.append({
            "t": round(t, 3), "kind": "fg", "app": pick_app(),
            "service": round(max(0.02, rng.gauss(0.09, 0.03)), 3),
            "cap": fg_cap,
        })
        rid += 1

    # 后台任务：周期提交，4~9 个阶段，每阶段 0.4~1.2s
    t = 5.0
    while t < duration:
        events.append({
            "t": round(t, 3), "kind": "bg", "app": pick_app(),
            "phases": [round(rng.uniform(0.4, 1.2), 2)
                       for _ in range(rng.randint(4, 9))],
        })
        t += bg_every + rng.uniform(-4, 4)

    events.sort(key=lambda e: e["t"])
    return {"seed": seed, "duration": duration, "apps": apps, "events": events}


def save_trace(trace: dict, path: str) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(trace, f, ensure_ascii=False, indent=1)


def load_trace(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)
