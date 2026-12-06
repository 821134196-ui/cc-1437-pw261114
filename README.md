# runtime-pool — 按需加载应用的运行池

离散事件模拟器：按需加载应用、前台调用有延迟上限、后台任务按阶段边界暂停、
空闲实例驻留进程占内存、回收耗时且中途可能来前台请求。
同一份混合负载 trace 可在不同回收策略下回放对照。

## 运行

```bash
python3 -m unittest discover -s tests   # 9 个行为测试
python3 run_replay.py                   # 生成 trace.json，跑 2x2 对照（2 策略 x 2 内存水位）
python3 run_replay.py --seed 42 --trace trace42.json   # 换负载
python3 run_replay.py --idle-s 25 --protect-s 25       # 对齐策略参数
```

## 设计

### 统一就绪状态机（`state.py`）

```
STARTING → IDLE ⇄ BUSY_FG / BUSY_BG → IDLE → RECLAIMING → GONE
              ↑                            ↗ (未过不可返回点可中止回收，回到 IDLE)
```

全系统只有一个就绪谓词 `is_ready(inst)`（即 `IDLE`），三条决策路径共用：

| 决策路径 | 位置 | 约束 |
|---|---|---|
| 队列派发 | `Engine._drain` | 只派给 `is_ready` 实例 |
| 实例复用 | `Engine._find_ready` | 只在 `is_ready` 中挑选 |
| 缩容决策 | `Policy.select_victims` | 只从 `is_ready` 中选受害者 |

引擎在 `_dispatch_*` / `_begin_reclaim` 入口用 `assert is_ready` 强制不变量，
任何路径都无法绕过状态机私下认定"就绪"（有测试覆盖）。

### 关键机制（`engine.py`）

- **前台延迟上限**：每个前台调用带 deadline，到点未完成计超时
  （细分"排队超时 / 运行超时"）。
- **回收到一半来前台请求**：回收有耗时（teardown），前 `abort_frac`（默认 60%）
  为可中止窗口——窗口内同应用请求到达则作废回收、原实例直接复用
  （`reclaims_aborted` 计数）；过了不可返回点则等回收完成后冷启动。
- **后台任务阶段边界**：后台任务由若干阶段组成。同应用前台排队时，后台实例在
  **下一阶段边界**让出（不硬杀）；内存不足且无可回收空闲实例时，别的应用的
  后台任务也在阶段边界停下并把实例让出来回收。进度（已完成阶段）保留，可续跑。
- **误回收**：回收完成后 `wrong_reclaim_window`（默认 30s）内同应用又来活且
  无可复用实例 → 记一次误回收（同一次回收只记一次）。
- **内存口径**：`free_mem()` 实时计算，决策不看事件缓存值；
  `avg_held_mb` 单独统计 IDLE+RECLAIMING 这部分"留进程白占内存"的均值。

### 回收策略（`policies.py`）

**idle-timeout（基线）**：实例空闲满 `idle_s` 即回收，纯墙钟，不看热度不看压力。

**hotspot-guard（保护近期热点）**：
- 周期 tick（2s）维持空闲水位（默认 15% 容量）：只回收 `protect_s` 内
  没被用过的实例中**衰减热度最低**的，给突发冷启动预留内存；
- 压力回收顺序：未受保护（冷→热）→ 受保护（冷→热）→ 后台阶段边界停；
- 保护是偏好不是硬保证：有真实排队需求时受保护实例也可能被动用，但永远排最后。

## 实验结论（1778 次前台 + 34 个后台任务，Zipf 热点，12 应用共需 2128 MB）

| 内存上限 3000 MB（宽裕） | idle-timeout | hotspot-guard |
|---|---|---|
| 前台超时 | 36 (2.0%) | **7 (0.4%)** |
| 冷启动 | 260 | **66** |
| 误回收 | 215 | **33** |
| 平均空闲挂起内存 | 1753 MB | 2360 MB |

| 内存上限 1500 MB（紧张） | idle-timeout | hotspot-guard |
|---|---|---|
| 前台超时 | 104 (5.8%) | 98 (5.5%) |
| 冷启动 | 760 | 764 |
| 误回收 | 727 | 732 |

1. **内存宽裕时 hotspot-guard 全面占优**：idle-timeout 不看压力，内存够用也照钟
   回收，冷尾应用每次调用都冷启动；hotspot-guard 只为水位线回收，误回收降 85%，
   前台超时降 81%，代价是多挂起 ~600MB 空闲内存。
2. **内存紧张时两者趋同**：保护窗口变不出内存，两种策略被迫回收近似的工作集。
   hotspot-guard 略优（水位机制让冷启动不等回收）。
3. 结论在不同种子、参数对齐（idle_s = protect_s = 25）下均成立。
4. 教训（第一版 hotspot-guard 的反例）：只做懒回收不维持水位，热点实例占满内存，
   冷应用请求排队等回收+冷启动，前台超时反而飙升 3 倍 —— 保护热点必须搭配
   主动水位管理。

## 目录

```
runtime_pool/
  state.py      状态机 + 唯一就绪谓词
  model.py      App / Instance / Request / BgJob / Metrics / Config
  engine.py     离散事件引擎（调度、冷启动、阶段边界、回收中止、误回收判定）
  policies.py   idle-timeout 与 hotspot-guard
  workload.py   混合负载生成（Zipf 前台 + 分阶段后台）
  replay.py     trace 回放器
run_replay.py   对照实验入口
tests/          行为测试（回收中止、误回收、阶段边界、就绪一致性、确定性）
```

模拟核（状态机 + 策略接口）可直接对接到真实进程池：把 `emit/run` 换成事件循环、
把 load/teardown 换成真实的 fork/kill 即可，策略与就绪不变量保持不变。
