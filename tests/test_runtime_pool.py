"""运行池关键行为测试。

    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import unittest

from runtime_pool import (App, BgJob, Config, Engine, HotspotGuardPolicy,
                          IdleTimeoutPolicy, InstanceState as S, Request,
                          generate_trace, run_trace)
from runtime_pool.state import is_ready


def make_app(name="a", mem=100.0, load=1.0, teardown=1.0):
    return App(name=name, memory_mb=mem, load_s=load, teardown_s=teardown)


def fg(rid, app, t, cap=5.0, service=0.1):
    return Request(rid=rid, app=app, t_arrival=t, deadline=t + cap,
                   service_s=service)


class MidReclaimTests(unittest.TestCase):
    """回收到一半时前台请求抵达。"""

    def setUp(self):
        self.apps = {"a": make_app()}
        self.cfg = Config(abort_frac=0.6)   # 回收 1.0s，前 0.6s 可中止

    def _engine_with_reclaiming(self):
        """构造：实例已就绪，t=1.0 时开始回收（1.6 前可中止，2.0 完成）。"""
        eng = Engine(self.apps, 1000.0, HotspotGuardPolicy(protect_s=0), self.cfg)
        eng._start_instance("a")
        eng.run(1.0)                        # 冷启动完成 -> IDLE
        inst = next(iter(eng.instances.values()))
        self.assertTrue(is_ready(inst))
        eng._begin_reclaim(inst)            # now == 1.0
        self.assertIs(inst.state, S.RECLAIMING)
        return eng, inst

    def test_arrival_before_point_of_no_return_aborts_reclaim(self):
        eng, inst = self._engine_with_reclaiming()
        eng.emit(1.3, "fg_arrival", req=fg(1, "a", 1.3))
        eng.run(10.0)
        self.assertEqual(eng.m.reclaims_aborted, 1)     # 回收被救回
        self.assertEqual(eng.m.reclaims_done, 0)
        self.assertEqual(eng.m.fg_completed, 1)         # 原实例直接复用
        self.assertEqual(eng.m.fg_timeouts, 0)
        self.assertEqual(eng.m.loads, 1)                # 没有二次冷启动
        self.assertEqual(eng.m.wrong_reclaims, 0)

    def test_arrival_after_point_of_no_return_cold_starts(self):
        eng, inst = self._engine_with_reclaiming()
        eng.emit(1.7, "fg_arrival", req=fg(1, "a", 1.7))   # 已过 1.6 不可返回点
        eng.run(10.0)
        self.assertEqual(eng.m.reclaims_aborted, 0)
        self.assertEqual(eng.m.reclaims_done, 1)           # 旧实例回收完成
        self.assertEqual(eng.m.loads, 2)                   # 被迫新冷启动
        self.assertEqual(eng.m.fg_completed, 1)

    def test_reclaim_then_reneeded_within_window_is_wrong(self):
        eng, inst = self._engine_with_reclaiming()
        eng.emit(2.5, "fg_arrival", req=fg(1, "a", 2.5))   # 回收 2.0 完成后又来
        eng.run(10.0)
        self.assertEqual(eng.m.wrong_reclaims, 1)          # 记为误回收
        self.assertEqual(eng.m.loads, 2)

    def test_reneeded_after_window_is_not_wrong(self):
        eng, inst = self._engine_with_reclaiming()
        eng.cfg.wrong_reclaim_window = 1.0
        eng.emit(5.0, "fg_arrival", req=fg(1, "a", 5.0))   # 窗口外
        eng.run(10.0)
        self.assertEqual(eng.m.wrong_reclaims, 0)


class PhaseBoundaryTests(unittest.TestCase):
    """后台任务只能在阶段边界停下。"""

    def test_bg_yields_at_phase_boundary_for_same_app_fg(self):
        apps = {"a": make_app(load=0.5)}
        eng = Engine(apps, 100.0, HotspotGuardPolicy(), Config())  # 只够一个实例
        job = BgJob(jid=0, app="a", phases=[1.0, 1.0, 1.0], t_submit=0.0)
        eng.emit(0.0, "bg_submit", job=job)
        eng.emit(1.0, "fg_arrival", req=fg(1, "a", 1.0, service=0.2))
        eng.run(10.0)

        # 后台 0.5 加载完开跑，阶段边界在 1.5：前台必须等到 1.5 才上机
        self.assertEqual(eng.m.bg_preempted, 1)
        self.assertEqual(eng.m.fg_completed, 1)
        self.assertEqual(eng.m.bg_jobs_done, 1)            # 让出后任务续跑完成
        self.assertEqual(eng.m.bg_phases_done, 3)
        self.assertAlmostEqual(job.t_finish, 3.7)          # 1.5让出/1.7恢复/3.7完成

    def test_bg_reclaimed_at_phase_boundary_under_memory_pressure(self):
        # 两个应用各 100MB，容量 100MB：a 的后台占着实例，b 的前台来了
        # -> a 的后台在阶段边界被打断并回收；b 用完超时回收后，a 续跑完成
        apps = {"a": make_app("a"), "b": make_app("b")}
        eng = Engine(apps, 100.0, IdleTimeoutPolicy(idle_s=2.0), Config())
        job = BgJob(jid=0, app="a", phases=[1.0, 1.0], t_submit=0.0)
        eng.emit(0.0, "bg_submit", job=job)
        eng.emit(1.5, "fg_arrival", req=fg(1, "b", 1.5, cap=10.0))
        eng.run(20.0)

        self.assertEqual(eng.m.bg_preempted, 1)            # a 的后台在边界被打断
        self.assertEqual(eng.m.reclaims_done, 3)           # a 压力回收 + b 空闲超时 + a 完成后空闲超时
        self.assertEqual(eng.m.fg_completed, 1)            # b 完成冷启动并服务
        self.assertEqual(eng.m.bg_jobs_done, 1)            # a 的任务随后续跑完成


class ReadinessConsistencyTests(unittest.TestCase):
    """就绪状态一致性：任何路径都碰不到非 IDLE 实例。"""

    def test_replay_never_trips_readiness_asserts(self):
        # 引擎在派发/回收入口有 assert is_ready；跑完整回放不炸即一致
        trace = generate_trace(seed=3, duration=120.0, n_apps=6, fg_rate=4.0)
        for policy in (IdleTimeoutPolicy(idle_s=5.0), HotspotGuardPolicy(protect_s=8.0)):
            m = run_trace(trace, policy, capacity_mb=700.0)
            self.assertGreater(m.fg_arrived, 0)
            self.assertEqual(m.fg_completed + m.fg_timeouts, m.fg_arrived)

    def test_victims_are_always_ready(self):
        trace = generate_trace(seed=5, duration=120.0, n_apps=6, fg_rate=4.0)
        for policy in (IdleTimeoutPolicy(idle_s=5.0), HotspotGuardPolicy(protect_s=8.0)):
            eng_apps = {n: App(name=n, **s) for n, s in trace["apps"].items()}
            eng = Engine(eng_apps, 700.0, policy, Config())
            orig = eng._select_victims

            def checked(needed):
                for v in orig(needed):
                    self.assertTrue(is_ready(v))
                return orig(needed)

            eng._select_victims = checked
            rid = 0
            for ev in trace["events"]:
                if ev["kind"] == "fg":
                    eng.emit(ev["t"], "fg_arrival",
                             req=fg(rid, ev["app"], ev["t"], cap=ev["cap"],
                                    service=ev["service"]))
                    rid += 1
                else:
                    eng.emit(ev["t"], "bg_submit",
                             job=BgJob(jid=0, app=ev["app"],
                                       phases=list(ev["phases"]), t_submit=ev["t"]))
            eng.run(trace["duration"])


class ReplayDeterminismTests(unittest.TestCase):

    def test_same_trace_same_metrics(self):
        trace = generate_trace(seed=11, duration=120.0, n_apps=6)
        m1 = run_trace(trace, HotspotGuardPolicy(), 700.0).summary(120.0)
        m2 = run_trace(trace, HotspotGuardPolicy(), 700.0).summary(120.0)
        self.assertEqual(m1, m2)


if __name__ == "__main__":
    unittest.main()
