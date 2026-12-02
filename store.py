"""IPv4 退池演练的领域模型与持久化（SQLite）。

时间以整数秒（Unix 时间戳）存储。每个写操作都在 ``BEGIN IMMEDIATE`` 事务中
执行，SQLite 串行化写者，因此“确认 / 续租 / 释放”与“登记退池 / 完成交接”
并发时，总有一方先提交，另一方依据其已提交的状态判定规则，不会两边同时越线。

退池语义（只支持一个池、一个退池区间）：

* 登记退池时，若区间内存在**到期时刻晚于交接时刻**的有效租约，则列出这些地址
  并拒绝登记；此时租约与预留都不改动。
* 登记成功后，退池即生效：
    - 区间内不再登记预留，也不再接受新申请 / 确认（旧预留同样不能确认）；
    - 已有租约继续有效，但续租最多只能延到交接时刻；
    - 区间外照常办理。
* 区间内仍有未到期的租约或邀约时，网页列出这些占用地址并拒绝交接；
  全部释放或到期后（时钟推进到其到期之后）才显示可交接。

探测后申请（probe-then-apply）：

* 终端先发起“探测申请”，系统按当时账册（地址池 / 退池区间 / 租约邀约 /
  预留）自动选出第一个候选地址作为“待测地址”，探测期间**不占租约**，
  因此其他终端仍可对别的地址正常申请，网管也可同时预留该地址或登记退池。
* 模拟回报有三种：``idle``（空闲）/ ``occupied``（占用）/ ``timeout``（超时）。
  只有 ``idle`` 会在**回报处理时刻**重新核对地址池、退池区间、预留与占用；
  仍可自动分配才发出邀约。``occupied`` / ``timeout`` / 复核不通过都改探
  下一个候选；同一申请的 ``tried`` 集合保证每个地址最多探测一次。
* 每一轮探测带独立 fencing token（``<会话>-probe-<轮次>``），会话行只保留
  当前轮 token。换址会轮换 token，发邀约 / 失败 / 结束会清空 token 并进入
  终态；此后任何携带旧 token 或重复 token 的回报（迟到、重放）都判为
  stale：只记事件，不推进状态、不发邀约。
"""
import json
import re
import sqlite3
import threading
import time
from contextlib import contextmanager

DEFAULT_POOL_START = 0xC0000201  # 192.0.2.1
DEFAULT_POOL_SIZE = 254          # 192.0.2.1 - 192.0.2.254
DEFAULT_LEASE_SECONDS = 3600
OFFER_SECONDS = 300
MAX_POOL_SIZE = 65534

RETIRE_NONE = "none"
RETIRE_EFFECTIVE = "effective"

# 动作结果类型，供网页按类型着色
T_CONFIRM_RETIRED = "confirm_retired"
T_CONFIRM_OK = "confirm_ok"
T_RENEW_OK = "renew_ok"
T_RENEW_CAPPED = "renew_capped"
T_OFFER_OK = "offer_ok"
T_RELEASE_OK = "release_ok"

# 探测后申请：会话状态
PROBE_PROBING = "probing"    # 正在等待当前候选的回报
PROBE_OFFERED = "offered"    # 空闲回报复核通过，邀约已发出
PROBE_FAILED = "failed"     # 候选全部试完仍无地址
PROBE_ENDED = "ended"       # 终端 / 网管主动结束申请
PROBE_STATES = (PROBE_PROBING, PROBE_OFFERED, PROBE_FAILED, PROBE_ENDED)

# 模拟探测回报
PROBE_IDLE = "idle"
PROBE_OCCUPIED = "occupied"
PROBE_TIMEOUT = "timeout"
PROBE_RESULTS = (PROBE_IDLE, PROBE_OCCUPIED, PROBE_TIMEOUT)

PROBE_STATE_TEXT = {
    PROBE_PROBING: "探测中",
    PROBE_OFFERED: "已发邀约",
    PROBE_FAILED: "无可用地址",
    PROBE_ENDED: "已结束",
}
PROBE_RESULT_TEXT = {
    PROBE_IDLE: "空闲",
    PROBE_OCCUPIED: "占用",
    PROBE_TIMEOUT: "超时",
}

DEFAULT_CONFIG = {
    "pool_start": str(DEFAULT_POOL_START),
    "pool_size": str(DEFAULT_POOL_SIZE),
    "lease_seconds": str(DEFAULT_LEASE_SECONDS),
    "retire_start": "",
    "retire_end": "",
    "retire_handover": "",
    "retire_state": RETIRE_NONE,
    "handover_done": "0",
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    ip INTEGER PRIMARY KEY,
    state TEXT NOT NULL,          -- offered | active
    expires_at INTEGER NOT NULL,
    lease_until INTEGER NOT NULL,
    client TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS reservations (
    ip INTEGER PRIMARY KEY,
    client TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    ip INTEGER,
    detail TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS probe_sessions (
    id TEXT PRIMARY KEY,
    client TEXT NOT NULL,
    state TEXT NOT NULL,              -- probing | offered | failed | ended
    seq INTEGER NOT NULL DEFAULT 0,  -- 已进入的探测轮次，也是 token 序号
    current_ip INTEGER,              -- 当前待测地址（probing 时非空）
    current_token TEXT NOT NULL DEFAULT '',  -- 当前轮 fencing token；终态/发邀约后清空
    tried TEXT NOT NULL DEFAULT '[]',        -- JSON 数组：本申请已探测过的 IP（每地址至多一次）
    history TEXT NOT NULL DEFAULT '[]',       -- JSON 数组：每轮回报明细
    offer_ip INTEGER,                -- 复核通过并发出邀约的地址
    reason TEXT NOT NULL DEFAULT '',  -- 终态原因 / 失败说明
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
"""


class RuleError(Exception):
    """违反演练规则；消息直接展示给网页。"""

    def __init__(self, message, blockers=None):
        super().__init__(message)
        self.blockers = blockers or []


def fmt_ipv4(n):
    n = int(n) & 0xFFFFFFFF
    return ".".join(str((n >> s) & 0xFF) for s in (24, 16, 8, 0))


def ipv4_prefix(text):
    text = (text or "").strip()
    if "/" in text:
        text = text.split("/", 1)[0]
    parts = text.split(".")
    if len(parts) != 4:
        raise RuleError("IPv4 地址格式不当：%r" % text)
    n = 0
    for part in parts:
        if not part.isdigit() or (len(part) > 1 and part[0] == "0"):
            raise RuleError("IPv4 地址格式不当：%r" % text)
        v = int(part)
        if not 0 <= v <= 255:
            raise RuleError("IPv4 地址超出范围：%r" % text)
        n = (n << 8) | v
    return n


def parse_int(raw, name):
    raw = str(raw or "").strip()
    if not raw:
        raise RuleError("缺少%s" % name)
    try:
        return int(raw)
    except ValueError:
        raise RuleError("%s 必须是整数：%r" % (name, raw))


def normalize_datetime(raw):
    raw = (raw or "").strip().replace(" ", "T")
    if not raw:
        return ""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?", raw):
        raise RuleError("时间格式应为 YYYY-MM-DDTHH:MM")
    return raw


def to_epoch(raw, name):
    raw = normalize_datetime(raw)
    if not raw:
        raise RuleError("缺少%s" % name)
    if len(raw) == 16:
        raw += ":00"
    return int(time.mktime(time.strptime(raw, "%Y-%m-%dT%H:%M:%S")))


def from_epoch(value):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(int(value)))


class Store:
    def __init__(self, path, default_clock=None):
        self.path = path
        self._local = threading.local()
        self._seed_clock = int(time.time() if default_clock is None else default_clock)
        conn = self._conn()
        conn.executescript(SCHEMA)
        if conn.execute("SELECT value FROM config WHERE key='clock'").fetchone() is None:
            for key, value in DEFAULT_CONFIG.items():
                conn.execute(
                    "INSERT OR IGNORE INTO config(key, value) VALUES(?,?)", (key, value))
            conn.execute(
                "INSERT OR REPLACE INTO config(key, value) VALUES('clock', ?)",
                (str(self._seed_clock),))

    # ------------------------------------------------------------------ 连接
    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None,
                                   check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    @property
    def conn(self):
        return self._conn()

    @contextmanager
    def tx(self):
        """写事务：BEGIN IMMEDIATE 让退池与租约操作严格串行。"""
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise

    # ------------------------------------------------------------------ 配置
    def cfg(self, key):
        row = self._conn().execute(
            "SELECT value FROM config WHERE key=?", (key,)).fetchone()
        return row["value"] if row else DEFAULT_CONFIG.get(key, "")

    def _set(self, conn, key, value):
        conn.execute("INSERT OR REPLACE INTO config(key, value) VALUES(?,?)",
                     (key, str(value)))

    def _event(self, conn, at, kind, ip=None, detail=""):
        conn.execute(
            "INSERT INTO events(at, kind, ip, detail) VALUES(?,?,?,?)",
            (int(at), kind, ip, detail))

    @property
    def clock(self):
        return int(self.cfg("clock"))

    def pool(self):
        start = int(self.cfg("pool_start"))
        size = int(self.cfg("pool_size"))
        return start, start + size - 1

    def retire_range(self):
        if self.cfg("retire_state") == RETIRE_NONE:
            return None
        return int(self.cfg("retire_start")), int(self.cfg("retire_end"))

    def in_pool(self, ip):
        start, end = self.pool()
        return start <= ip <= end

    def in_retire_range(self, ip):
        rr = self.retire_range()
        return rr is not None and rr[0] <= ip <= rr[1]

    def state(self):
        start, end = self.pool()
        st = self.cfg("retire_state")
        retire = None
        if st != RETIRE_NONE:
            retire = {
                "start": int(self.cfg("retire_start")),
                "end": int(self.cfg("retire_end")),
                "handover": int(self.cfg("retire_handover")),
                "start_text": fmt_ipv4(int(self.cfg("retire_start"))),
                "end_text": fmt_ipv4(int(self.cfg("retire_end"))),
                "handover_text": from_epoch(int(self.cfg("retire_handover"))),
                "handover_done": self.cfg("handover_done") == "1",
            }
        return {
            "clock": self.clock,
            "clock_text": from_epoch(self.clock),
            "pool_start": start,
            "pool_end": end,
            "pool_start_text": fmt_ipv4(start),
            "pool_end_text": fmt_ipv4(end),
            "pool_size": end - start + 1,
            "lease_seconds": int(self.cfg("lease_seconds")),
            "retire": retire,
            "retire_state": st,
            "handover_done": self.cfg("handover_done") == "1",
        }

    # ------------------------------------------------------------------ 查询
    def reservations(self):
        rows = self._conn().execute(
            "SELECT * FROM reservations ORDER BY ip").fetchall()
        effective = self.cfg("retire_state") == RETIRE_EFFECTIVE
        return [{
            "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]), "client": r["client"],
            "created_text": from_epoch(r["created_at"]),
            "in_retire_range": self.in_retire_range(r["ip"]),
            "confirmable": not (effective and self.in_retire_range(r["ip"])),
        } for r in rows]

    def leases(self):
        """页面展示：所有租约行及其对外状态。"""
        now = self.clock
        effective = self.cfg("retire_state") == RETIRE_EFFECTIVE
        rows = []
        for r in self._conn().execute("SELECT * FROM leases ORDER BY ip").fetchall():
            if r["expires_at"] <= now:
                display = "expired"
            elif r["state"] == "offered":
                display = "offered"
            elif effective and self.in_retire_range(r["ip"]):
                display = "retired"
            else:
                display = "active"
            rows.append({
                "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]),
                "state": display, "client": r["client"],
                "expires_text": from_epoch(r["expires_at"]),
                "lease_until_text": from_epoch(r["lease_until"]),
                "in_retire_range": self.in_retire_range(r["ip"]),
                "note": r["note"],
            })
        return rows

    def occupied_in_retire_range(self):
        """仍占用退池段、会阻塞交接的租约（含未到期邀约）。"""
        rr = self.retire_range()
        if rr is None:
            return []
        now = self.clock
        rows = self._conn().execute(
            "SELECT * FROM leases WHERE ip BETWEEN ? AND ? "
            "AND state IN ('offered','active') AND expires_at>? ORDER BY ip",
            (rr[0], rr[1], now)).fetchall()
        return [{
            "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]),
            "type": "offer" if r["state"] == "offered" else "lease",
            "client": r["client"],
            "expires_text": from_epoch(r["expires_at"]),
        } for r in rows]

    def events(self, limit=100):
        rows = self._conn().execute(
            "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [{
            "at_text": from_epoch(r["at"]), "kind": r["kind"],
            "ip_text": fmt_ipv4(r["ip"]) if r["ip"] is not None else "—",
            "detail": r["detail"],
        } for r in rows]

    def handover_status(self):
        """返回 (是否可交接, 说明, 阻塞列表)。"""
        st = self.state()
        if st["retire_state"] == RETIRE_NONE:
            return False, "尚未设置退池计划", []
        if st["retire"]["handover_done"]:
            return False, "已完成交接，退池区间已交给静态设备", []
        blockers = self.occupied_in_retire_range()
        handover = st["retire"]["handover"]
        if blockers:
            return False, ("区间内仍有 %d 个地址占用，须全部释放或到期后才能交接"
                           % len(blockers)), blockers
        if st["clock"] < handover:
            return False, ("区间内已无占用；演练时钟到达交接时刻 %s 后即可交接"
                           % from_epoch(handover)), []
        return True, "区间内已无占用且已到交接时刻，可以交接", []

    # ------------------------------------------------------------------ 配置操作
    def configure_pool(self, start_raw, size_raw, lease_seconds_raw):
        start = ipv4_prefix(start_raw)
        size = parse_int(size_raw, "池大小")
        lease_seconds = parse_int(lease_seconds_raw, "租期秒数")
        if start + size - 1 > 0xFFFFFFFF:
            raise RuleError("地址池越过 IPv4 上界")
        if not 1 <= size <= MAX_POOL_SIZE:
            raise RuleError("池大小须在 1..%d" % MAX_POOL_SIZE)
        if lease_seconds <= 0:
            raise RuleError("租期秒数必须为正")
        with self.tx() as conn:
            if conn.execute("SELECT COUNT(*) FROM leases").fetchone()[0]:
                raise RuleError("已有租约记录，不能再改地址池")
            if self.cfg("retire_state") != RETIRE_NONE:
                raise RuleError("已有退池计划，不能再改地址池")
            self._set(conn, "pool_start", start)
            self._set(conn, "pool_size", size)
            self._set(conn, "lease_seconds", lease_seconds)
            self._event(conn, self.clock, "configure", None,
                        "地址池 %s - %s，共 %d 个，租期 %d 秒"
                        % (fmt_ipv4(start), fmt_ipv4(start + size - 1),
                           size, lease_seconds))

    def reserve(self, ip_raw, client):
        ip = ipv4_prefix(ip_raw)
        client = (client or "").strip() or "静态设备"
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if not self.in_pool(ip):
                raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
            if self.cfg("retire_state") == RETIRE_EFFECTIVE and self.in_retire_range(ip):
                raise RuleError("退池已生效：区间内 %s 不再预留地址" % fmt_ipv4(ip))
            active = conn.execute(
                "SELECT 1 FROM leases WHERE ip=? AND state IN ('offered','active') "
                "AND expires_at>?", (ip, now)).fetchone()
            if active:
                raise RuleError("%s 正被占用，无法预留" % fmt_ipv4(ip))
            cur = conn.execute(
                "INSERT OR IGNORE INTO reservations(ip, client, created_at) "
                "VALUES(?,?,?)", (ip, client, now))
            if not cur.rowcount:
                raise RuleError("%s 已有预留" % fmt_ipv4(ip))
            self._event(conn, now, "reserve", ip, "为 %s 预留" % client)

    def unreserve(self, ip_raw):
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            cur = conn.execute("DELETE FROM reservations WHERE ip=?", (ip,))
            if not cur.rowcount:
                raise RuleError("%s 没有预留" % fmt_ipv4(ip))
            self._event(conn, now, "unreserve", ip, "取消预留")

    # ------------------------------------------------------------------ 退池
    def plan_retire(self, start_raw, end_raw, handover_raw):
        """登记退池；成功后立即生效。"""
        start = ipv4_prefix(start_raw)
        end = ipv4_prefix(end_raw)
        handover = to_epoch(handover_raw, "交接时刻")
        if start > end:
            raise RuleError("退池区间起点晚于终点")
        pool_start, pool_end = self.pool()
        if start < pool_start or end > pool_end:
            raise RuleError("退池区间必须位于地址池 %s - %s 内"
                            % (fmt_ipv4(pool_start), fmt_ipv4(pool_end)))
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if self.cfg("retire_state") != RETIRE_NONE:
                raise RuleError("已存在退池计划，请先重置演练")
            if handover <= now:
                raise RuleError("交接时刻必须晚于当前演练时钟 %s" % from_epoch(now))
            rows = conn.execute(
                "SELECT * FROM leases WHERE ip BETWEEN ? AND ? AND state='active' "
                "AND expires_at>? ORDER BY ip", (start, end, handover)).fetchall()
            blockers = [{
                "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]), "client": r["client"],
                "expires_text": from_epoch(r["expires_at"]),
            } for r in rows]
            if blockers:
                lines = ["拒绝退池：以下 %d 个地址的租约晚于交接时刻 %s 才到期。"
                         "未做任何改动，租约与预留保持不变："
                         % (len(blockers), from_epoch(handover))]
                for b in blockers:
                    lines.append("  %s（%s，到期 %s）"
                                 % (b["ip_text"], b["client"], b["expires_text"]))
                raise RuleError("\n".join(lines), blockers)
            self._set(conn, "retire_start", start)
            self._set(conn, "retire_end", end)
            self._set(conn, "retire_handover", handover)
            self._set(conn, "retire_state", RETIRE_EFFECTIVE)
            self._set(conn, "handover_done", "0")
            self._event(conn, now, "retire-effective", None,
                        "退池生效：%s - %s 停止分配，交接时刻 %s"
                        % (fmt_ipv4(start), fmt_ipv4(end), from_epoch(handover)))
        return {"start": start, "end": end, "handover": handover}

    def execute_handover(self):
        """区间内无占用时完成交接。"""
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if self.cfg("retire_state") == RETIRE_NONE:
                raise RuleError("尚未设置退池区间")
            if self.cfg("handover_done") == "1":
                raise RuleError("已经完成交接")
            handover = int(self.cfg("retire_handover"))
            if now < handover:
                raise RuleError("演练时钟尚未到达交接时刻 %s"
                                % from_epoch(handover))
            start = int(self.cfg("retire_start"))
            end = int(self.cfg("retire_end"))
            rows = conn.execute(
                "SELECT * FROM leases WHERE ip BETWEEN ? AND ? "
                "AND state IN ('offered','active') AND expires_at>? ORDER BY ip",
                (start, end, now)).fetchall()
            if rows:
                lines = ["拒绝交接：区间内仍有 %d 个地址占用，须全部释放或到期："
                         % len(rows)]
                for r in rows:
                    lines.append("  %s（%s，到期 %s）"
                                 % (fmt_ipv4(r["ip"]), r["client"],
                                    from_epoch(r["expires_at"])))
                raise RuleError("\n".join(lines))
            self._set(conn, "handover_done", "1")
            self._event(conn, now, "handover", None,
                        "交接完成：%s - %s 已交给静态设备"
                        % (fmt_ipv4(start), fmt_ipv4(end)))
        return {"start": start, "end": end}

    # ------------------------------------------------------------------ 终端
    def tick(self, seconds):
        seconds = parse_int(seconds, "推进秒数")
        if seconds < 0:
            raise RuleError("演练时钟只能向前推进")
        with self.tx() as conn:
            now = int(self.cfg("clock")) + seconds
            self._set(conn, "clock", now)
            # 过期的邀约自动失效（邀约只是短期占位，不产生租约）
            conn.execute(
                "DELETE FROM leases WHERE state='offered' AND expires_at<=?", (now,))
            self._event(conn, now, "tick", None, "演练时钟推进 %d 秒" % seconds)
        return now

    def _pick_free(self, conn, now):
        start, end = self.pool()
        for ip in range(start, end + 1):
            if self.in_retire_range(ip):
                continue
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                continue
            if conn.execute("SELECT 1 FROM reservations WHERE ip=?",
                            (ip,)).fetchone():
                continue
            return ip
        return None

    def apply(self, client, ip_raw=""):
        """终端申请（DHCPDISCOVER 类比），产生短期邀约。"""
        client = (client or "").strip() or "终端"
        requested = ipv4_prefix(ip_raw) if (ip_raw or "").strip() else None
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            start, end = self.pool()
            ip = requested
            if ip is None:
                ip = self._pick_free(conn, now)
                if ip is None:
                    raise RuleError("池内没有可分配地址（区间已列入退池）")
            if not (start <= ip <= end):
                raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
            if self.in_retire_range(ip):
                raise RuleError("退池已生效：区间内 %s 不再接受申请" % fmt_ipv4(ip))
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                raise RuleError("%s 正被占用，无法申请" % fmt_ipv4(ip))
            res = conn.execute(
                "SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
            if res is not None and res["client"] != client:
                raise RuleError("%s 已预留给 %s" % (fmt_ipv4(ip), res["client"]))
            # 邀约最多占用 min(租期, 300) 秒，之后自动失效
            expiry = now + min(int(self.cfg("lease_seconds")), OFFER_SECONDS)
            conn.execute(
                "INSERT OR REPLACE INTO leases(ip, state, expires_at, lease_until, "
                "client, note) VALUES(?,?,?,?,?,?)",
                (ip, "offered", expiry, expiry, client,
                 "预留设备" if res else "新申请"))
            self._event(conn, now, T_OFFER_OK, ip, "%s 申请到邀约" % client)
            return {"ok": True, "type": T_OFFER_OK, "ip": ip,
                    "message": "申请成功：%s 获得邀约，请在 %s 前确认"
                    % (fmt_ipv4(ip), from_epoch(expiry))}

    def confirm(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            return self._confirm_locked(conn, client, ip, now)

    def _confirm_locked(self, conn, client, ip, now):
        start, end = self.pool()
        if not (start <= ip <= end):
            raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
        res = conn.execute(
            "SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
        lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()

        if self.in_retire_range(ip):
            self._event(conn, now, T_CONFIRM_RETIRED, ip,
                        "%s 尝试确认退池区间内的地址" % client)
            if res is not None:
                return {"ok": False, "type": T_CONFIRM_RETIRED, "ip": ip,
                        "message": "退池已生效：区间内不再预留地址，"
                                   "旧预留 %s 不能确认" % fmt_ipv4(ip)}
            return {"ok": False, "type": T_CONFIRM_RETIRED, "ip": ip,
                    "message": "退池已生效：%s 属于退池区间，不能再分配"
                    % fmt_ipv4(ip)}

        if lease is not None and lease["expires_at"] > now \
                and lease["state"] == "active":
            raise RuleError("%s 已有有效租约（%s），如需延长请用续租"
                            % (fmt_ipv4(ip), lease["client"]))
        if lease is not None and lease["state"] == "offered" \
                and lease["expires_at"] > now and lease["client"] != client:
            raise RuleError("%s 的邀约属于 %s，不能由 %s 确认"
                            % (fmt_ipv4(ip), lease["client"], client))
        if res is not None and res["client"] != client:
            raise RuleError("%s 已预留给 %s，不能由 %s 确认"
                            % (fmt_ipv4(ip), res["client"], client))
        from_offer = (lease is not None and lease["state"] == "offered"
                      and lease["expires_at"] > now)
        return self._grant(conn, client, ip, now, res, from_offer)

    def _grant(self, conn, client, ip, now, res, from_offer):
        expiry = now + int(self.cfg("lease_seconds"))
        conn.execute(
            "INSERT OR REPLACE INTO leases(ip, state, expires_at, lease_until, "
            "client, note) VALUES(?,?,?,?,?,?)",
            (ip, "active", expiry, expiry, client,
             "预留设备" if res else ("由邀约确认" if from_offer else "")))
        self._event(conn, now, T_CONFIRM_OK, ip, "%s 确认租约" % client)
        return {"ok": True, "type": T_CONFIRM_OK, "ip": ip,
                "message": "确认成功：%s 租约至 %s"
                % (fmt_ipv4(ip), from_epoch(expiry))}

    def renew(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
            if lease is None:
                raise RuleError("%s 没有租约" % fmt_ipv4(ip))
            if lease["client"] != client:
                raise RuleError("%s 的租约属于 %s，不能由 %s 续租"
                                % (fmt_ipv4(ip), lease["client"], client))
            if lease["expires_at"] <= now:
                raise RuleError("%s 的租约已于 %s 到期，需重新确认"
                                % (fmt_ipv4(ip), from_epoch(lease["expires_at"])))
            if lease["state"] != "active":
                raise RuleError("%s 尚未确认，请先确认邀约" % fmt_ipv4(ip))

            duration = int(self.cfg("lease_seconds"))
            new_expiry = now + duration
            capped = False
            handover = None
            if self.in_retire_range(ip):
                # 退池生效后：续租最多延到交接时刻
                handover = int(self.cfg("retire_handover"))
                if new_expiry > handover:
                    new_expiry = handover
                    capped = True
            if new_expiry <= lease["expires_at"]:
                reason = ("（最多延到交接时刻 %s）" % from_epoch(handover)
                          if handover is not None else "")
                return {"ok": True, "type": T_RENEW_OK, "ip": ip,
                        "message": "续租未延长：%s 租约仍至 %s%s"
                        % (fmt_ipv4(ip), from_epoch(lease["expires_at"]), reason)}
            conn.execute(
                "UPDATE leases SET expires_at=?, lease_until=? WHERE ip=?",
                (new_expiry, new_expiry, ip))
            self._event(conn, now, T_RENEW_CAPPED if capped else T_RENEW_OK, ip,
                        "%s 续租至 %s%s"
                        % (client, from_epoch(new_expiry),
                           "（止于交接时刻）" if capped else ""))
            return {"ok": True, "type": T_RENEW_CAPPED if capped else T_RENEW_OK,
                    "ip": ip,
                    "message": "续租成功：%s 租约至 %s%s"
                    % (fmt_ipv4(ip), from_epoch(new_expiry),
                       "（最多延到交接时刻）" if capped else "")}

    def release(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
            if lease is None:
                raise RuleError("%s 没有租约" % fmt_ipv4(ip))
            if lease["client"] != client:
                raise RuleError("%s 的租约属于 %s，不能由 %s 释放"
                                % (fmt_ipv4(ip), lease["client"], client))
            if lease["expires_at"] <= now:
                raise RuleError("%s 的租约已于 %s 到期，无需释放"
                                % (fmt_ipv4(ip), from_epoch(lease["expires_at"])))
            conn.execute("DELETE FROM leases WHERE ip=?", (ip,))
            self._event(conn, now, T_RELEASE_OK, ip, "%s 释放" % client)
            extra = "（区间内占用减少）" if self.in_retire_range(ip) else ""
            return {"ok": True, "type": T_RELEASE_OK, "ip": ip,
                    "message": "已释放 %s%s" % (fmt_ipv4(ip), extra)}

    def auto_renew(self, client):
        client = (client or "").strip() or "终端"
        with self.tx() as conn:
            row = conn.execute(
                "SELECT ip FROM leases WHERE client=? AND state='active' "
                "AND expires_at>? ORDER BY ip LIMIT 1",
                (client, int(self.cfg("clock")))).fetchone()
            if row is None:
                raise RuleError("%s 没有可续租的有效租约" % client)
            ip = row["ip"]
        return self.renew(client, fmt_ipv4(ip))

    def auto_release(self, client):
        client = (client or "").strip() or "终端"
        with self.tx() as conn:
            row = conn.execute(
                "SELECT ip FROM leases WHERE client=? AND state='active' "
                "AND expires_at>? ORDER BY ip LIMIT 1",
                (client, int(self.cfg("clock")))).fetchone()
            if row is None:
                raise RuleError("%s 没有可释放的有效租约" % client)
            ip = row["ip"]
        return self.release(client, fmt_ipv4(ip))

    # ------------------------------------------------------------------ 探测后申请
    def _probe_row(self, row):
        return {
            "id": row["id"],
            "client": row["client"],
            "state": row["state"],
            "seq": row["seq"],
            "current_ip": row["current_ip"],
            "current_token": row["current_token"],
            "tried": json.loads(row["tried"] or "[]"),
            "history": json.loads(row["history"] or "[]"),
            "offer_ip": row["offer_ip"],
            "reason": row["reason"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _probe_view(self, row):
        """对外视图：补充 IP 文本、回报中文、邀约租约的最新状态。"""
        p = self._probe_row(row)
        now = self.clock
        p["state_text"] = PROBE_STATE_TEXT.get(p["state"], p["state"])
        p["current_ip_text"] = fmt_ipv4(p["current_ip"]) if p["current_ip"] is not None else ""
        p["offer_ip_text"] = fmt_ipv4(p["offer_ip"]) if p["offer_ip"] is not None else ""
        p["tried_text"] = [fmt_ipv4(x) for x in p["tried"]]
        for h in p["history"]:
            h["ip_text"] = fmt_ipv4(h["ip"]) if h.get("ip") is not None else "—"
            h["result_text"] = PROBE_RESULT_TEXT.get(h.get("result"), h.get("result", ""))
            h["at_text"] = from_epoch(h["at"]) if h.get("at") is not None else ""
        p["created_text"] = from_epoch(p["created_at"])
        p["updated_text"] = from_epoch(p["updated_at"])
        p["offer_status"] = ""
        if p["offer_ip"] is not None:
            lease = self._conn().execute(
                "SELECT state, expires_at FROM leases WHERE ip=?",
                (p["offer_ip"],)).fetchone()
            if lease is None or lease["expires_at"] <= now:
                p["offer_status"] = "expired"
            elif lease["state"] == "active":
                p["offer_status"] = "active"
            else:
                p["offer_status"] = "offered"
        return p

    def probe_sessions(self):
        rows = self._conn().execute(
            "SELECT * FROM probe_sessions ORDER BY rowid DESC").fetchall()
        return [self._probe_view(r) for r in rows]

    def probe_get(self, sid):
        row = self._conn().execute(
            "SELECT * FROM probe_sessions WHERE id=?", (sid,)).fetchone()
        return self._probe_view(row) if row is not None else None

    def _update_probe(self, conn, sid, **fields):
        """按关键字更新 probe_sessions；tried/history 自动 JSON 序列化。"""
        if not fields:
            return
        sets, vals = [], []
        for key, value in fields.items():
            if key in ("tried", "history"):
                value = json.dumps(value)
            sets.append("%s=?" % key)
            vals.append(value)
        vals.append(sid)
        conn.execute("UPDATE probe_sessions SET %s WHERE id=?" % ", ".join(sets), vals)

    def _probe_candidates(self, conn, now, tried):
        """按**当前账册**顺序产出可自动探测的候选：

        池内、不在退池区间、没有未过期租约/邀约、没有预留、且不在本申请
        已探测集合中。探测本身不写租约，所以等待回报期间不阻塞任何人。
        """
        start, end = self.pool()
        rr = self.retire_range()
        tried_set = set(tried)
        for ip in range(start, end + 1):
            if ip in tried_set:
                continue
            if rr is not None and rr[0] <= ip <= rr[1]:
                continue
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                continue
            if conn.execute("SELECT 1 FROM reservations WHERE ip=?",
                            (ip,)).fetchone():
                continue
            yield ip

    def _probe_recheck(self, conn, ip, now):
        """空闲回报到达时，按当时的池 / 退池区间 / 预留 / 占用复核。

        全部通过返回 None；否则返回不可分配的中文原因。
        """
        start, end = self.pool()
        if not (start <= ip <= end):
            return "地址 %s 已不在当前地址池 %s–%s 内" % (
                fmt_ipv4(ip), fmt_ipv4(start), fmt_ipv4(end))
        rr = self.retire_range()
        if rr is not None and rr[0] <= ip <= rr[1]:
            return "地址 %s 已落入退池区间 %s–%s，区间内停止分配" % (
                fmt_ipv4(ip), fmt_ipv4(rr[0]), fmt_ipv4(rr[1]))
        lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
        if lease is not None and lease["expires_at"] > now:
            if lease["state"] == "offered":
                return "地址 %s 已有未过期邀约（属于 %s）" % (
                    fmt_ipv4(ip), lease["client"])
            return "地址 %s 已有有效租约（属于 %s，到期 %s）" % (
                fmt_ipv4(ip), lease["client"], from_epoch(lease["expires_at"]))
        res = conn.execute("SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
        if res is not None:
            return "地址 %s 已被网管预留（预留设备 %s）" % (
                fmt_ipv4(ip), res["client"])
        return None

    def _probe_exhaustion_reason(self, history, tried):
        parts = ["%s 回报%s" % (fmt_ipv4(h["ip"]),
                               PROBE_RESULT_TEXT.get(h["result"], h["result"]))
                 for h in history]
        return ("已按顺序探测 %s 共 %d 个地址（同一申请每个地址最多探测一次）；"
                "回报经过：%s。池内其余地址在选候选时已被退池区间 / 租约邀约 / "
                "预留排除。" % ("、".join(fmt_ipv4(x) for x in tried) or "无",
                                len(tried), "；".join(parts) or "无回报"))

    def _probe_advance(self, conn, sess, tried, history, now, reason_note):
        """当前候选收尾（占用/超时/复核不过）后轮换到下一候选；试完则失败。"""
        sid = sess["id"]
        nxt = next(self._probe_candidates(conn, now, tried), None)
        if nxt is None:
            reason = ("候选已全部试完，仍拿不到可自动分配的地址。"
                      + self._probe_exhaustion_reason(history, tried))
            if history:
                history[-1].setdefault("detail", "无更多可探候选，申请失败")
            self._update_probe(conn, sid, state=PROBE_FAILED,
                               current_ip=None, current_token="",
                               tried=tried, history=history, reason=reason,
                               updated_at=now)
            self._event(conn, now, "probe-fail", None,
                        "探测申请 %s（终端 %s）失败：%s" % (sid, sess["client"], reason))
            return {"stale": False, "advanced": PROBE_FAILED, "notice": reason}
        seq = sess["seq"] + 1
        token = "%s-probe-%d" % (sid, seq)
        if history:
            history[-1].setdefault(
                "detail", "改探下一候选 %s（第 %d 轮）" % (fmt_ipv4(nxt), seq))
        self._update_probe(conn, sid, state=PROBE_PROBING, seq=seq,
                           current_ip=nxt, current_token=token,
                           tried=tried, history=history, reason="",
                           updated_at=now)
        self._event(conn, now, "probe-switch", nxt,
                   "探测申请 %s：%s；改探下一候选 %s（第 %d 轮）"
                   % (sid, reason_note, fmt_ipv4(nxt), seq))
        return {"stale": False, "advanced": PROBE_PROBING,
                "notice": "%s；已自动改探下一候选 %s。"
                          % (reason_note, fmt_ipv4(nxt))}

    def probe_start(self, client):
        """发起“探测后申请”：自动选出第一个待测候选并进入等待回报状态。"""
        client = (client or "").strip() or "探测终端"
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            sid = "P-%04d" % (conn.execute(
                "SELECT COUNT(*) FROM probe_sessions").fetchone()[0] + 1)
            tried, history = [], []
            first = next(self._probe_candidates(conn, now, tried), None)
            if first is None:
                start, end = self.pool()
                reason = ("开始探测时已没有可自动选出的待测地址：池 %s–%s 内的地址"
                          "均被退池区间、未过期租约/邀约或预留排除。"
                          % (fmt_ipv4(start), fmt_ipv4(end)))
                conn.execute(
                    "INSERT INTO probe_sessions(id,client,state,seq,current_ip,"
                    "current_token,tried,history,offer_ip,reason,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (sid, client, PROBE_FAILED, 0, None, "",
                     json.dumps(tried), json.dumps(history), None, reason, now, now))
                self._event(conn, now, "probe-start", None,
                            "%s 发起探测申请 %s：%s" % (client, sid, reason))
            else:
                token = "%s-probe-1" % sid
                conn.execute(
                    "INSERT INTO probe_sessions(id,client,state,seq,current_ip,"
                    "current_token,tried,history,offer_ip,reason,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (sid, client, PROBE_PROBING, 1, first, token,
                     json.dumps(tried), json.dumps(history), None, "", now, now))
                self._event(conn, now, "probe-start", first,
                            "%s 发起探测后申请 %s：自动选出待测地址 %s（第 1 轮，"
                            "探测期间不占租约，等待模拟回报）"
                            % (client, sid, fmt_ipv4(first)))
        return self.probe_get(sid)

    def probe_report(self, sid, token, result):
        """提交一次模拟探测回报。

        fencing：只有会话处于 probing 且 token 等于当前轮 token 才推进；
        换址轮换 token、发邀约/失败/结束清空 token 后，旧 token 或重复
        token 的回报一律记为 stale 并忽略。
        """
        result = (result or "").strip()
        if result not in PROBE_RESULTS:
            raise RuleError("未知的探测回报类型：%r（应为 idle / occupied / timeout）"
                            % result)
        token = (token or "").strip()
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            row = conn.execute(
                "SELECT * FROM probe_sessions WHERE id=?", (sid,)).fetchone()
            if row is None:
                raise RuleError("探测申请 %s 不存在（演练可能已被重置）" % sid)
            sess = self._probe_row(row)

            if sess["state"] != PROBE_PROBING or not token \
                    or token != sess["current_token"]:
                old = next((h for h in sess["history"] if h.get("token") == token), None)
                stale_ip = old["ip"] if old is not None else sess["current_ip"]
                self._event(
                    conn, now, "probe-stale", stale_ip,
                    "忽略 %s（终端 %s）对旧探测地址 %s 的%s回报：携带 token=%s，"
                    "当前 token=%s，会话状态=%s；判定为换址前旧探测或重复/迟到"
                    "回报，不推进申请、不发邀约"
                    % (sid, sess["client"],
                       fmt_ipv4(stale_ip) if stale_ip is not None else "—",
                       PROBE_RESULT_TEXT[result], token or "（空）",
                       sess["current_token"] or "（无）",
                       PROBE_STATE_TEXT[sess["state"]]))
                out = {"stale": True, "advanced": None,
                       "notice": "已忽略该回报：它属于换址前的旧探测，或是重复/迟到"
                                 "回报；当前申请不会被推进，也不会多发邀约。"}
            else:
                ip = sess["current_ip"]
                history = sess["history"] + [{
                    "seq": sess["seq"], "ip": ip, "token": token,
                    "result": result, "at": now,
                }]
                tried = list(sess["tried"])
                if ip not in tried:
                    tried.append(ip)

                if result == PROBE_IDLE:
                    blocked = self._probe_recheck(conn, ip, now)
                    if blocked is None:
                        expiry = now + min(int(self.cfg("lease_seconds")), OFFER_SECONDS)
                        history[-1]["detail"] = (
                            "按当时池 / 退池区间 / 预留 / 占用复核通过，已发邀约 %s"
                            % fmt_ipv4(ip))
                        conn.execute(
                            "INSERT OR REPLACE INTO leases(ip, state, expires_at, "
                            "lease_until, client, note) VALUES(?,?,?,?,?,?)",
                            (ip, "offered", expiry, expiry, sess["client"],
                             "探测后申请"))
                        self._update_probe(
                            conn, sid, state=PROBE_OFFERED, current_ip=ip,
                            current_token="", tried=tried, history=history,
                            offer_ip=ip,
                            reason="探测回报空闲；已按回报时刻的地址池、退池区间、"
                                   "预留和占用重新核对，仍可自动分配，邀约已发出"
                                   "（%s 前确认）" % from_epoch(expiry),
                            updated_at=now)
                        self._event(conn, now, T_OFFER_OK, ip,
                                    "探测申请 %s（%s）：%s 回报空闲且复核通过，"
                                    "发出邀约" % (sid, sess["client"], fmt_ipv4(ip)))
                        out = {"stale": False, "advanced": PROBE_OFFERED,
                               "notice": "候选 %s 回报空闲；按当时的地址池、退池区间、"
                                         "预留和占用重新核对仍可自动分配，已发出邀约，"
                                         "请在 %s 前确认。"
                                         % (fmt_ipv4(ip), from_epoch(expiry))}
                    else:
                        history[-1]["detail"] = "回报空闲，但复核未通过：" + blocked
                        self._event(conn, now, "probe-recheck-block", ip,
                                    "探测申请 %s：候选 %s 回报空闲，复核发现%s；"
                                    "该地址不可分配，改探下一候选"
                                    % (sid, fmt_ipv4(ip), blocked))
                        out = self._probe_advance(
                            conn, sess, tried, history, now,
                            "%s 回报空闲，但复核时%s" % (fmt_ipv4(ip), blocked))
                else:
                    label = PROBE_RESULT_TEXT[result]
                    self._event(conn, now, "probe-report-" + result, ip,
                                "探测申请 %s（%s）：候选 %s 模拟回报%s"
                                % (sid, sess["client"], fmt_ipv4(ip), label))
                    out = self._probe_advance(
                        conn, sess, tried, history, now,
                        "%s 回报%s" % (fmt_ipv4(ip), label))
        out["session"] = self.probe_get(sid)
        return out

    def probe_end(self, sid):
        """结束探测申请；此后该会话的任何回报都被 fencing 忽略。"""
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            row = conn.execute(
                "SELECT * FROM probe_sessions WHERE id=?", (sid,)).fetchone()
            if row is None:
                raise RuleError("探测申请 %s 不存在（演练可能已被重置）" % sid)
            sess = self._probe_row(row)
            if sess["state"] in (PROBE_ENDED, PROBE_FAILED):
                notice = "探测申请 %s 已是终态（%s）。" % (
                    sid, PROBE_STATE_TEXT[sess["state"]])
            else:
                self._update_probe(
                    conn, sid, state=PROBE_ENDED, current_ip=None,
                    current_token="", reason="终端主动结束申请；旧探测的迟到/重复"
                                              "回报将被忽略", updated_at=now)
                self._event(conn, now, "probe-end", sess["current_ip"],
                            "%s 结束探测申请 %s（原待测 %s）；此后旧回报不再推进"
                            "申请或发出邀约"
                            % (sess["client"], sid,
                               fmt_ipv4(sess["current_ip"])
                               if sess["current_ip"] is not None else "—"))
                notice = "探测申请 %s 已结束；此后携带旧 token 的迟到/重复回报都不会" \
                         "推进申请或多发邀约。" % sid
        return {"stale": False, "advanced": PROBE_ENDED, "notice": notice,
                "session": self.probe_get(sid)}

    def reset(self):
        """清空演练数据，恢复默认配置与当前时钟。"""
        with self.tx() as conn:
            for table in ("leases", "reservations", "events", "probe_sessions"):
                conn.execute("DELETE FROM %s" % table)
            for key, value in DEFAULT_CONFIG.items():
                self._set(conn, key, value)
            self._set(conn, "clock", int(time.time()))
