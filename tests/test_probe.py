"""探测后申请（probe-then-apply）状态机自测。

覆盖：自动选候选、空闲/占用/超时流转、每地址至多一次、空闲回报时刻的
四重复核（池 / 退池区间 / 预留 / 占用）、探测期间其他终端申请、探测期间
预留与登记退池、耗尽原因、token fencing（迟到 / 重复 / 结束后）、
重置清理，以及“空闲回报 vs 网管预留”的并发交错。
"""
import os
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import store as domain  # noqa: E402

POOL = "192.0.2.1"
NOW = 1700000000
LEASE = 600


def ip(x):
    return "192.0.2.%d" % x


def n(x):
    return domain.ipv4_prefix(ip(x))


class ProbeBase(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "probe.db")
        self.s = domain.Store(self.path, default_clock=NOW)
        self.s.configure_pool(POOL, "12", str(LEASE))

    def tearDown(self):
        self.s.conn.close()

    def start(self, client="probe-a"):
        return self.s.probe_start(client)

    def report(self, session, result, token=None):
        return self.s.probe_report(
            session["id"],
            token if token is not None else session["current_token"],
            result)

    def lease_row(self, x):
        return self.s.conn.execute(
            "SELECT * FROM leases WHERE ip=?", (n(x),)).fetchone()

    def offer_event_count(self, x):
        return self.s.conn.execute(
            "SELECT COUNT(*) FROM events WHERE kind='offer_ok' AND ip=?",
            (n(x),)).fetchone()[0]

    def last_stale_detail(self):
        row = self.s.conn.execute(
            "SELECT detail FROM events WHERE kind='probe-stale' "
            "ORDER BY id DESC LIMIT 1").fetchone()
        return row["detail"] if row else ""


class StartAndFlow(ProbeBase):
    def test_start_auto_selects_first_free_and_waits(self):
        p = self.start()
        self.assertEqual(p["id"], "P-0001")
        self.assertEqual(p["state"], domain.PROBE_PROBING)
        self.assertEqual(p["current_ip"], n(1))
        self.assertEqual(p["current_ip_text"], ip(1))
        self.assertEqual(p["current_token"], "P-0001-probe-1")
        self.assertEqual(p["seq"], 1)
        self.assertEqual(p["tried"], [])
        # 探测不占租约
        self.assertIsNone(self.lease_row(1))
        self.assertEqual(self.s.probe_get(p["id"])["state"], domain.PROBE_PROBING)

    def test_occupied_timeout_idle_chain_offers(self):
        p = self.start()
        r1 = self.report(p, domain.PROBE_OCCUPIED)
        self.assertEqual(r1["advanced"], domain.PROBE_PROBING)
        p2 = r1["session"]
        self.assertEqual(p2["current_ip_text"], ip(2))
        self.assertEqual(p2["current_token"], "P-0001-probe-2")
        self.assertEqual(p2["tried"], [n(1)])

        r2 = self.report(p2, domain.PROBE_TIMEOUT)
        p3 = r2["session"]
        self.assertEqual(p3["current_ip_text"], ip(3))
        self.assertEqual(p3["tried"], [n(1), n(2)])

        r3 = self.report(p3, domain.PROBE_IDLE)
        self.assertEqual(r3["advanced"], domain.PROBE_OFFERED)
        p4 = r3["session"]
        self.assertEqual(p4["state"], domain.PROBE_OFFERED)
        self.assertEqual(p4["offer_ip"], n(3))
        self.assertEqual(p4["current_token"], "")
        # 邀约与普通申请同构：300 秒占位、备注标明探测来源
        row = self.lease_row(3)
        self.assertEqual(row["state"], "offered")
        self.assertEqual(row["client"], "probe-a")
        self.assertEqual(row["note"], "探测后申请")
        self.assertEqual(row["expires_at"], NOW + domain.OFFER_SECONDS)
        # 邀约可走既有确认流程转有效租约
        ok = self.s.confirm("probe-a", ip(3))
        self.assertEqual(ok["type"], domain.T_CONFIRM_OK)
        self.assertEqual(self.lease_row(3)["state"], "active")
        self.assertEqual(self.lease_row(3)["expires_at"], NOW + LEASE)

    def test_duplicate_winning_report_is_idempotent(self):
        p = self.start()
        p2 = self.report(p, "occupied")["session"]
        p3 = self.report(p2, "timeout")["session"]
        winning_token = p3["current_token"]
        r = self.report(p3, "idle")
        self.assertEqual(r["advanced"], "offered")
        pid = p["id"]
        self.assertEqual(self.offer_event_count(3), 1)

        # 同一空闲回报重复两次：token 已随发邀约失效，必须 stale 且不新增邀约
        for _ in range(2):
            dup = self.s.probe_report(pid, winning_token, "idle")
            self.assertTrue(dup["stale"])
            self.assertEqual(dup["session"]["state"], "offered")
        self.assertEqual(self.offer_event_count(3), 1)
        self.assertEqual(len(self.s.probe_get(pid)["history"]), 3)
        self.assertEqual(
            self.s.conn.execute(
                "SELECT COUNT(*) FROM leases WHERE ip=?", (n(3),)).fetchone()[0], 1)

    def test_late_old_token_after_switch_cannot_advance(self):
        p = self.start()
        t1 = p["current_token"]
        r = self.s.probe_report(p["id"], t1, "occupied")
        p2 = r["session"]
        t2 = p2["current_token"]
        self.assertEqual(p2["current_ip"], n(2))

        # 换址到 .2 之后，.1 的旧探测才回报“空闲”（迟到）
        late = self.s.probe_report(p["id"], t1, "idle")
        self.assertTrue(late["stale"])
        sess = late["session"]
        self.assertEqual(sess["state"], "probing")
        self.assertEqual(sess["current_ip"], n(2))
        self.assertEqual(sess["current_token"], t2)
        self.assertIsNone(self.lease_row(1), "迟到的旧空闲回报不得补发邀约")
        self.assertIn(ip(1), self.last_stale_detail())

        # 当前轮 token 仍可正常推进
        ok = self.s.probe_report(p["id"], t2, "idle")
        self.assertEqual(ok["advanced"], "offered")
        self.assertEqual(ok["session"]["offer_ip"], n(2))

    def test_replay_of_previous_round_after_switch_is_stale(self):
        p = self.start()
        r1 = self.report(p, "occupied")
        old_entry = r1["session"]["history"][-1]
        # 页面上的“重放上一回报”按钮就是重放上一轮 token
        replay = self.s.probe_report(p["id"], old_entry["token"], old_entry["result"])
        self.assertTrue(replay["stale"])
        self.assertEqual(replay["session"]["current_ip"], n(2))


class RecheckAtReportTime(ProbeBase):
    def test_reservation_during_probe_blocks_idle_and_switches(self):
        p = self.start()  # 候选 .1，正在等待
        self.s.reserve(ip(1), "static-admin")  # 网管在等待期间预留待测地址
        out = self.report(p, "idle")
        self.assertEqual(out["advanced"], "probing")
        sess = out["session"]
        self.assertEqual(sess["current_ip"], n(2))
        self.assertIn("预留", out["notice"])
        self.assertIsNone(self.lease_row(1), "被预留地址不得发邀约")
        self.assertTrue(any(r["ip_text"] == ip(1) for r in self.s.reservations()))

        out2 = self.report(sess, "idle")
        self.assertEqual(out2["advanced"], "offered")
        self.assertEqual(out2["session"]["offer_ip"], n(2))

    def test_retire_range_registered_during_probe_blocks(self):
        p = self.start()  # .1 待测，此时还没有退池区间
        self.s.plan_retire(ip(1), ip(3), domain.from_epoch(NOW + 3600))
        out = self.report(p, "idle")
        self.assertEqual(out["advanced"], "probing")
        sess = out["session"]
        self.assertIn("退池", out["notice"])
        # 新候选选择直接跳过整个退池区间 .1-.3
        self.assertEqual(sess["current_ip"], n(4))
        out2 = self.report(sess, "idle")
        self.assertEqual(out2["session"]["offer_ip"], n(4))

    def test_other_terminal_completes_other_address_while_waiting(self):
        p = self.start()  # .1 等待中
        r = self.s.apply("other-term", ip(5))
        self.assertEqual(r["type"], domain.T_OFFER_OK)
        self.assertEqual(self.s.confirm("other-term", ip(5))["type"],
                         domain.T_CONFIRM_OK)
        out = self.report(p, "idle")
        self.assertEqual(out["advanced"], "offered")
        self.assertEqual(out["session"]["offer_ip"], n(1))
        self.assertEqual(self.lease_row(1)["client"], "probe-a")
        self.assertEqual(self.lease_row(5)["state"], "active")

    def test_other_terminal_grabs_same_candidate_recheck_blocks(self):
        p = self.start()
        self.s.apply("racer", ip(1))  # 另一终端走普通申请拿下同一地址的邀约
        out = self.report(p, "idle")
        self.assertEqual(out["advanced"], "probing")
        self.assertEqual(out["session"]["current_ip"], n(2))
        self.assertIsNotNone(self.lease_row(1))
        self.assertEqual(self.lease_row(1)["client"], "racer")

    def test_pool_change_makes_candidate_out_of_pool(self):
        # 探测建立后若地址池被改小（有探测会话但无租约时允许改池），
        # 空闲复核按“当时的池”判定不可分配并换址。
        p = self.start()  # .1
        # 直接在事务里更新池配置，模拟管理员把池改成 .10-.12
        with self.s.tx() as conn:
            self.s._set(conn, "pool_start", n(10))
            self.s._set(conn, "pool_size", 3)
        out = self.report(p, "idle")
        self.assertEqual(out["advanced"], "probing")
        sess = out["session"]
        self.assertIn("不在当前地址池", out["notice"])
        # 下一候选按新池选择：.10（.1 已 tried）
        self.assertEqual(sess["current_ip"], n(10))


class ExhaustionAndEnd(ProbeBase):
    def test_exhaustion_explains_each_address_once(self):
        path = os.path.join(tempfile.mkdtemp(), "exhaust.db")
        s = domain.Store(path, default_clock=NOW)
        s.configure_pool(POOL, "3", str(LEASE))
        try:
            p = s.probe_start("ex")
            self.assertEqual(p["current_ip"], n(1))
            s1 = s.probe_report(p["id"], p["current_token"], "occupied")["session"]
            self.assertEqual(s1["current_ip"], n(2))
            s2 = s.probe_report(p["id"], s1["current_token"], "occupied")["session"]
            self.assertEqual(s2["current_ip"], n(3))
            last_token = s2["current_token"]
            r3 = s.probe_report(p["id"], last_token, "occupied")
            sess = r3["session"]
            self.assertEqual(sess["state"], domain.PROBE_FAILED)
            self.assertIsNone(sess["current_ip"])
            self.assertEqual(sess["current_token"], "")
            self.assertEqual(sess["tried"], [n(1), n(2), n(3)])
            self.assertEqual(len(set(sess["tried"])), 3)
            for x in (1, 2, 3):
                self.assertIn(ip(x), sess["reason"])
            self.assertIn("最多探测一次", sess["reason"])
            self.assertEqual(s.leases(), [])
            # 终态后的回报（即使 token 形式上是最后一轮）也被忽略
            after = s.probe_report(p["id"], last_token, "occupied")
            self.assertTrue(after["stale"])
            self.assertEqual(s.probe_get(p["id"])["state"], domain.PROBE_FAILED)
        finally:
            s.conn.close()

    def test_start_without_any_candidate_fails_with_reason(self):
        path = os.path.join(tempfile.mkdtemp(), "nocand.db")
        s = domain.Store(path, default_clock=NOW)
        s.configure_pool(POOL, "2", str(LEASE))
        s.reserve(ip(1), "static-1")
        s.reserve(ip(2), "static-2")
        try:
            p = s.probe_start("nobody")
            self.assertEqual(p["state"], domain.PROBE_FAILED)
            self.assertIsNone(p["current_ip"])
            self.assertIn("没有可自动选出", p["reason"])
        finally:
            s.conn.close()

    def test_end_session_fences_pending_report(self):
        p = self.start()
        t = p["current_token"]
        ended = self.s.probe_end(p["id"])
        self.assertEqual(ended["session"]["state"], domain.PROBE_ENDED)
        out = self.s.probe_report(p["id"], t, "idle")
        self.assertTrue(out["stale"])
        self.assertIsNone(self.lease_row(1))
        # 重复结束不报错
        again = self.s.probe_end(p["id"])
        self.assertEqual(again["session"]["state"], domain.PROBE_ENDED)

    def test_unknown_session_and_bad_result(self):
        with self.assertRaises(domain.RuleError):
            self.s.probe_report("P-9999", "x", "idle")
        with self.assertRaises(domain.RuleError):
            self.s.probe_end("P-9999")
        p = self.start()
        with self.assertRaises(domain.RuleError):
            self.s.probe_report(p["id"], p["current_token"], "bogus")

    def test_reset_clears_probe_sessions(self):
        p = self.start()
        self.s.reset()
        self.assertEqual(self.s.probe_sessions(), [])
        self.assertIsNone(self.s.probe_get(p["id"]))

    def test_two_sessions_are_independent(self):
        p1 = self.start("client-1")
        p2 = self.start("client-2")  # 探测不互斥，两个会话都从 .1 开始
        self.assertEqual(p1["current_ip"], n(1))
        self.assertEqual(p2["current_ip"], n(1))
        r1 = self.report(p1, "occupied")  # p1 换 .2
        self.assertEqual(r1["session"]["current_ip"], n(2))
        r2 = self.report(p2, "idle")      # p2 的 .1 复核通过 -> 邀约 .1
        self.assertEqual(r2["advanced"], "offered")
        self.assertEqual(r2["session"]["offer_ip"], n(1))
        self.assertEqual(self.lease_row(1)["client"], "client-2")
        # p1 仍在探测 .2，token 互不干扰
        self.assertEqual(self.s.probe_get(p1["id"])["current_token"],
                         "P-0001-probe-2")


class ProbeReserveRace(ProbeBase):
    def test_idle_report_races_reserve_during_wait(self):
        """空闲回报处理与网管预留并发：事务串行，两种结局都必须自洽。

        * 回报先提交：复核通过并产生邀约 -> 预留因“正被占用”被拒，无预留行；
        * 预留先提交：空闲复核发现预留 -> 换候选，.1 无邀约、预留保留。
        任何一轮都不得同时出现 .1 的预留与邀约/租约。
        """
        for attempt in range(20):
            path = os.path.join(tempfile.mkdtemp(), "probe-race.db")
            setup = domain.Store(path, default_clock=NOW)
            setup.configure_pool(POOL, "12", str(LEASE))
            p = setup.probe_start("racer")
            sid, token = p["id"], p["current_token"]
            setup.conn.close()

            outcomes = {}
            errors = []
            barrier = threading.Barrier(2)

            def report():
                st = domain.Store(path)
                barrier.wait()
                try:
                    outcomes["report"] = st.probe_report(sid, token, "idle")
                except domain.RuleError as exc:
                    errors.append("report:%s" % exc)
                finally:
                    st.conn.close()

            def reserve():
                st = domain.Store(path)
                barrier.wait()
                try:
                    st.reserve(ip(1), "static-admin")
                    outcomes["reserve"] = "ok"
                except domain.RuleError as exc:
                    outcomes["reserve_error"] = str(exc)
                finally:
                    st.conn.close()

            ts = [threading.Thread(target=report), threading.Thread(target=reserve)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            self.assertEqual(errors, [], (attempt, errors))

            check = domain.Store(path)
            sess = check.probe_get(sid)
            res = check.conn.execute(
                "SELECT 1 FROM reservations WHERE ip=?", (n(1),)).fetchone()
            lease = check.conn.execute(
                "SELECT state,client FROM leases WHERE ip=?", (n(1),)).fetchone()
            if res is not None:
                # 预留先赢：复核必须挡住空闲回报
                self.assertIsNone(lease, (attempt, outcomes))
                self.assertEqual(sess["state"], domain.PROBE_PROBING,
                                 (attempt, sess["state"]))
                self.assertEqual(sess["current_ip"], n(2), (attempt, sess))
                self.assertEqual(outcomes.get("reserve"), "ok", (attempt, outcomes))
                self.assertEqual(outcomes["report"]["advanced"],
                                 domain.PROBE_PROBING, (attempt, outcomes))
            else:
                # 回报先赢：邀约已建，预留被拒
                self.assertIsNotNone(lease, (attempt, outcomes))
                self.assertEqual(lease["state"], "offered")
                self.assertEqual(lease["client"], "racer")
                self.assertEqual(sess["state"], domain.PROBE_OFFERED)
                self.assertEqual(sess["offer_ip"], n(1))
                self.assertNotIn("reserve", outcomes, (attempt, outcomes))
                self.assertIn("reserve_error", outcomes, (attempt, outcomes))
            check.conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
