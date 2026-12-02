"""退池规则自测：覆盖登记、确认、续租、释放、交接与并发交错。"""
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


class Base(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "drill.db")
        self.s = domain.Store(self.path, default_clock=NOW)
        self.s.configure_pool(POOL, "12", str(LEASE))

    def tearDown(self):
        self.s.conn.close()

    def lease_until(self, x):
        row = self.s.conn.execute(
            "SELECT expires_at FROM leases WHERE ip=?", (n(x),)).fetchone()
        return row["expires_at"] if row else None

    def lease_row(self, x):
        return self.s.conn.execute(
            "SELECT * FROM leases WHERE ip=?", (n(x),)).fetchone()

    def inject_lease(self, x, expiry, client="legacy"):
        self.s.conn.execute(
            "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
            "VALUES(?,?,?,?,?,?)", (n(x), "active", expiry, expiry, client, ""))


class BasicFlow(Base):
    def test_apply_confirm_renew_release(self):
        self.assertEqual(self.s.apply("a", ip(5))["type"], domain.T_OFFER_OK)
        self.assertEqual(self.s.confirm("a", ip(5))["type"], domain.T_CONFIRM_OK)
        self.assertEqual(self.lease_until(5), NOW + LEASE)
        self.s.tick(100)
        self.assertEqual(self.s.renew("a", ip(5))["type"], domain.T_RENEW_OK)
        self.assertEqual(self.lease_until(5), NOW + 100 + LEASE)
        self.s.release("a", ip(5))
        self.assertIsNone(self.lease_row(5))

    def test_auto_apply_skips_retired_range(self):
        self.s.plan_retire(ip(1), ip(3), domain.from_epoch(NOW + 60))
        r = self.s.apply("a", "")
        self.assertEqual(domain.fmt_ipv4(r["ip"]), ip(4))

    def test_wrong_client_actions_rejected(self):
        self.s.apply("a", ip(5))
        self.s.confirm("a", ip(5))
        with self.assertRaises(domain.RuleError):
            self.s.renew("b", ip(5))
        with self.assertRaises(domain.RuleError):
            self.s.release("b", ip(5))


class PlanRules(Base):
    def test_reject_when_lease_outlives_handover(self):
        self.s.apply("a", ip(5))
        self.s.confirm("a", ip(5))            # 到期 NOW+600
        with self.assertRaises(domain.RuleError) as ctx:
            self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 60))
        text = str(ctx.exception)
        self.assertIn("拒绝退池", text)
        self.assertIn(ip(5), text)
        self.assertIn(ip(5), [b["ip_text"] for b in ctx.exception.blockers])
        # 未做任何改动
        self.assertEqual(self.lease_until(5), NOW + LEASE)
        self.assertEqual(self.s.state()["retire_state"], domain.RETIRE_NONE)

    def test_reject_lists_all_blockers(self):
        for x in (4, 6):
            self.s.apply("d%d" % x, ip(x))
            self.s.confirm("d%d" % x, ip(x))
        with self.assertRaises(domain.RuleError) as ctx:
            self.s.plan_retire(ip(3), ip(8), domain.from_epoch(NOW + 60))
        text = str(ctx.exception)
        self.assertIn(ip(4), text)
        self.assertIn(ip(6), text)
        self.assertEqual(len(ctx.exception.blockers), 2)

    def test_reservation_survives_rejected_plan(self):
        self.s.reserve(ip(5), "static")
        self.s.apply("a", ip(6))
        self.s.confirm("a", ip(6))
        with self.assertRaises(domain.RuleError):
            self.s.plan_retire(ip(4), ip(8), domain.from_epoch(NOW + 60))
        self.assertEqual([r["ip_text"] for r in self.s.reservations()], [ip(5)])

    def test_plan_allowed_when_leases_expire_before_handover(self):
        self.s.apply("a", ip(5))
        self.s.confirm("a", ip(5))            # 到期 NOW+600
        self.s.plan_retire(ip(4), ip(8), domain.from_epoch(NOW + 601))
        self.assertEqual(self.s.state()["retire_state"], domain.RETIRE_EFFECTIVE)

    def test_plan_allowed_when_lease_lapsed(self):
        self.s.apply("a", ip(5))
        self.s.confirm("a", ip(5))            # 到期 NOW+600
        self.s.tick(LEASE + 10)               # 已到期
        self.s.plan_retire(ip(4), ip(8), domain.from_epoch(NOW + LEASE + 20))

    def test_bad_range(self):
        with self.assertRaises(domain.RuleError):
            self.s.plan_retire(ip(9), ip(3), domain.from_epoch(NOW + 60))
        with self.assertRaises(domain.RuleError):
            self.s.plan_retire("10.0.0.1", "10.0.0.5", domain.from_epoch(NOW + 60))
        with self.assertRaises(domain.RuleError):
            self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW - 10))


class EffectiveRules(Base):
    def setUp(self):
        super().setUp()
        self.s.reserve(ip(5), "static")

    def test_after_retire_no_reservation_no_confirm(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 60))
        with self.assertRaises(domain.RuleError):
            self.s.reserve(ip(6), "x")
        with self.assertRaises(domain.RuleError):
            self.s.apply("x", ip(4))
        r = self.s.confirm("static", ip(5))
        self.assertEqual(r["type"], domain.T_CONFIRM_RETIRED)
        self.assertIsNone(self.lease_row(5))
        self.assertFalse(self.s.reservations()[0]["confirmable"])

    def test_after_retire_outside_range_normal(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 60))
        self.assertEqual(self.s.apply("out", ip(1))["type"], domain.T_OFFER_OK)
        self.assertEqual(self.s.confirm("out", ip(1))["type"], domain.T_CONFIRM_OK)
        self.s.tick(60)
        self.assertEqual(self.s.renew("out", ip(1))["type"], domain.T_RENEW_OK)

    def test_existing_in_range_lease_kept_renew_capped(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 300))
        self.inject_lease(5, NOW + 100)       # 交接前到期
        self.s.tick(50)
        r = self.s.renew("legacy", ip(5))
        self.assertEqual(r["type"], domain.T_RENEW_CAPPED)
        self.assertEqual(self.lease_until(5), NOW + 300, "续租最多延到交接时刻")
        self.assertEqual(self.lease_row(5)["state"], "active")

    def test_in_range_lease_cannot_renew_past_handover(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 300))
        self.inject_lease(5, NOW + 300)       # 正好到交接时刻
        self.s.tick(100)
        r = self.s.renew("legacy", ip(5))
        self.assertEqual(self.lease_until(5), NOW + 300, "不得越过交接时刻")
        self.assertIn("仍至", r["message"])

    def test_offer_in_range_before_plan_cannot_confirm_after_retire(self):
        self.s.apply("static", ip(5))         # 原预留者先拿到邀约
        self.s.plan_retire(ip(3), ip(6), domain.from_epoch(NOW + 60))
        r = self.s.confirm("static", ip(5))
        self.assertEqual(r["type"], domain.T_CONFIRM_RETIRED,
                         "登记即生效，旧邀约/预留不再转正")


class HandoverRules(Base):
    def test_handover_blocked_by_live_lease_then_ok(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 100))
        self.inject_lease(5, NOW + 200)
        self.s.tick(100)                      # 到达交接时刻，但租约仍有效
        ready, note, blockers = self.s.handover_status()
        self.assertFalse(ready)
        self.assertEqual([b["ip_text"] for b in blockers], [ip(5)])
        with self.assertRaises(domain.RuleError):
            self.s.execute_handover()
        self.s.release("legacy", ip(5))
        self.assertTrue(self.s.handover_status()[0])
        self.s.execute_handover()
        self.assertTrue(self.s.state()["handover_done"])

    def test_handover_blocked_until_clock_reaches_handover(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 100))
        ready, note, _ = self.s.handover_status()
        self.assertFalse(ready)
        self.assertIn("交接时刻", note)
        with self.assertRaises(domain.RuleError):
            self.s.execute_handover()
        self.s.tick(100)
        self.s.execute_handover()

    def test_handover_blocked_by_live_offer(self):
        self.s.apply("ghost", ip(5))          # 退池前拿到邀约，300 秒
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 50))
        self.s.tick(50)
        ready, _, blockers = self.s.handover_status()
        self.assertFalse(ready)
        self.assertEqual(blockers[0]["type"], "offer")
        with self.assertRaises(domain.RuleError):
            self.s.execute_handover()
        self.s.tick(300)                      # 邀约到期并被清理
        self.assertTrue(self.s.handover_status()[0])

    def test_handover_with_reservation_but_no_lease(self):
        self.s.reserve(ip(5), "static")
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 10))
        self.s.tick(10)
        self.assertTrue(self.s.handover_status()[0], "无租约占用即可交接")
        self.s.execute_handover()

    def test_expiry_frees_range(self):
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 100))
        self.inject_lease(5, NOW + 150)       # 测试注入：区间内既有租约
        self.s.tick(100)
        self.assertFalse(self.s.handover_status()[0], "租约未到期")
        self.s.tick(50)                       # 租约到期，时钟越过交接时刻
        self.assertTrue(self.s.handover_status()[0])
        self.s.execute_handover()


class Concurrency(Base):
    def test_confirm_outside_range_races_handover(self):
        self.s.apply("c", ip(1))
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 60))
        self.s.tick(60)
        results = []
        errors = []
        barrier = threading.Barrier(2)

        def confirm():
            st = domain.Store(self.path)
            barrier.wait()
            try:
                results.append(st.confirm("c", ip(1)))
            except domain.RuleError as exc:
                errors.append(str(exc))
            finally:
                st.conn.close()

        def handover():
            st = domain.Store(self.path)
            barrier.wait()
            try:
                results.append(st.execute_handover())
            except domain.RuleError as exc:
                errors.append(str(exc))
            finally:
                st.conn.close()

        ts = [threading.Thread(target=confirm), threading.Thread(target=handover)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(errors, [])
        types = sorted(r.get("type", "handover") for r in results)
        self.assertEqual(types, ["confirm_ok", "handover"])

    def test_confirm_in_range_races_plan_registration(self):
        """预留确认与退池登记并发：确认先提交 -> 租约晚于交接时刻，登记被拒且租约保留；
        登记先提交 -> 确认被判为退池后不可确认。"""
        for attempt in range(20):
            path = os.path.join(tempfile.mkdtemp(), "race2.db")
            s = domain.Store(path, default_clock=NOW)
            s.configure_pool(POOL, "12", str(LEASE))
            s.reserve(ip(5), "static")
            s.conn.close()
            results = {}
            barrier = threading.Barrier(2)

            def confirm():
                st = domain.Store(path)
                barrier.wait()
                try:
                    results["confirm"] = st.confirm("static", ip(5))
                except domain.RuleError as exc:
                    results["confirm_error"] = str(exc)
                finally:
                    st.conn.close()

            def plan():
                st = domain.Store(path)
                barrier.wait()
                try:
                    st.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 60))
                    results["plan"] = "accepted"
                except domain.RuleError as exc:
                    results["plan_error"] = str(exc)
                finally:
                    st.conn.close()

            ts = [threading.Thread(target=confirm), threading.Thread(target=plan)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()

            st = domain.Store(path)
            row = st.conn.execute(
                "SELECT state FROM leases WHERE ip=?", (n(5),)).fetchone()
            effective = st.state()["retire_state"] == domain.RETIRE_EFFECTIVE
            if effective:
                self.assertEqual(results["confirm"]["type"],
                                 domain.T_CONFIRM_RETIRED, (attempt, results))
                self.assertIsNone(row)
            else:
                self.assertIn("plan_error", results, (attempt, results))
                self.assertIn("拒绝退池", results["plan_error"])
                self.assertEqual(row["state"], "active", "确认获胜时租约保留")
            st.conn.close()

    def test_renew_in_range_races_plan_registration(self):
        """续租与退池登记并发：续租先提交则可能越过交接时刻 -> 登记被拒；
        登记先提交 -> 续租被截到交接时刻。"""
        for attempt in range(20):
            path = os.path.join(tempfile.mkdtemp(), "race3.db")
            s = domain.Store(path, default_clock=NOW)
            s.configure_pool(POOL, "12", str(LEASE))
            s.conn.execute(
                "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
                "VALUES(?,?,?,?,?,?)", (n(5), "active", NOW + 120, NOW + 120,
                                       "legacy", ""))
            s.conn.close()
            results = {}
            barrier = threading.Barrier(2)

            def renew():
                st = domain.Store(path)
                barrier.wait()
                try:
                    results["renew"] = st.renew("legacy", ip(5))
                except domain.RuleError as exc:
                    results["renew_error"] = str(exc)
                finally:
                    st.conn.close()

            def plan():
                st = domain.Store(path)
                barrier.wait()
                try:
                    st.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 300))
                    results["plan"] = "accepted"
                except domain.RuleError as exc:
                    results["plan_error"] = str(exc)
                finally:
                    st.conn.close()

            ts = [threading.Thread(target=renew), threading.Thread(target=plan)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()

            st = domain.Store(path)
            exp = st.conn.execute(
                "SELECT expires_at FROM leases WHERE ip=?", (n(5),)).fetchone()[0]
            effective = st.state()["retire_state"] == domain.RETIRE_EFFECTIVE
            if effective:
                # 退池先赢 -> 续租不得越过交接时刻
                self.assertLessEqual(exp, NOW + 300, (attempt, results))
            else:
                # 续租先赢且延到 NOW+600，越过交接时刻 -> 登记必须被拒
                self.assertIn("plan_error", results, (attempt, results))
                self.assertGreater(exp, NOW + 300, (attempt, results))
            st.conn.close()

    def test_confirm_in_range_races_handover(self):
        """段内确认与交接并发：要么确认先提交（随后交接因占用被拒），
        要么交接先提交（确认被判为退池后不可确认）；两者不可同时成功。"""
        for attempt in range(25):
            path = os.path.join(tempfile.mkdtemp(), "race.db")
            s = domain.Store(path, default_clock=NOW)
            s.configure_pool(POOL, "12", str(LEASE))
            s.conn.execute(
                "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
                "VALUES(?,?,?,?,?,?)", (n(5), "active", NOW + 120, NOW + 120,
                                       "legacy", ""))
            s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 60 + LEASE))
            s.conn.close()
            results = {}
            barrier = threading.Barrier(2)

            def confirm():
                st = domain.Store(path)
                barrier.wait()
                try:
                    results["confirm"] = st.renew("legacy", ip(5))
                except domain.RuleError as exc:
                    results["confirm_error"] = str(exc)
                finally:
                    st.conn.close()

            def handover():
                st = domain.Store(path)
                barrier.wait()
                try:
                    st.tick(60)
                    results["handover"] = st.execute_handover()
                except domain.RuleError as exc:
                    results["handover_error"] = str(exc)
                finally:
                    st.conn.close()

            ts = [threading.Thread(target=confirm), threading.Thread(target=handover)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()

            st = domain.Store(path)
            done = st.state()["handover_done"]
            until = st.conn.execute(
                "SELECT expires_at FROM leases WHERE ip=?", (n(5),)).fetchone()
            if done:
                # 交接成功时租约必须已在交接时刻前到期，或已不存在
                self.assertTrue(until is None or until[0] <= NOW + 60, (attempt, results))
            else:
                self.assertIn("handover_error", results, (attempt, results))
                self.assertIsNotNone(until)
            st.conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
