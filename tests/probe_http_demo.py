"""探测后申请的 HTTP 端到端实测脚本（对运行中的 Flask 服务跑完整演示）。

用法：
    python app.py                 # 或 docker compose up --build
    python tests/probe_http_demo.py http://127.0.0.1:8000

覆盖任务要求的三个必测项 + 周边语义：
  1. 换址：占用 -> 超时 -> 空闲复核通过 -> 邀约 -> 确认；
     等待期间另一终端对别的地址申请/确认成功；
     换址后的旧 token 迟到回报、发邀约后的重复回报都被 fencing 忽略且不新增邀约。
  2. 探测期间网管预留待测地址 / 登记覆盖待测地址的退池区间，空闲复核失败后换址。
  3. 重复回报（赢的那一轮重放两次）幂等；结束申请后旧回报被忽略。
  4. 候选耗尽时返回带原因的 failed 会话；无 JS 的表单 PRG 路径同样可用。

任何断言失败都会以非零码退出。
"""
import http.cookiejar
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

JAR = http.cookiejar.CookieJar()
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(JAR))

FAILURES = []
CHECKS = 0


def check(name, cond, detail=""):
    global CHECKS
    CHECKS += 1
    print("  [%s] %s%s" % ("PASS" if cond else "FAIL", name,
                           (" — " + detail) if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def post_form(path, **data):
    """普通表单 POST（走 PRG），返回 (flash 列表 [(cat,msg)], 最终 HTML)。"""
    req = urllib.request.Request(
        BASE + path, data=urllib.parse.urlencode(data).encode(), method="POST")
    html = OPENER.open(req, timeout=30).read().decode()
    flashes = re.findall(r'<div class="flash (\w+)">(.*?)</div>', html, re.S)
    return flashes, html


def post_json(path, **data):
    body = urllib.parse.urlencode(data).encode()
    req = urllib.request.Request(
        BASE + path, data=body, method="POST",
        headers={"X-Probe-Json": "1",
                 "Content-Type": "application/x-www-form-urlencoded"})
    try:
        with OPENER.open(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def get_json(path):
    with OPENER.open(BASE + path, timeout=30) as resp:
        return json.loads(resp.read().decode())


def get_html():
    return OPENER.open(BASE + "/", timeout=30).read().decode()


def flash_text(flashes):
    return " | ".join(msg.strip() for _cat, msg in flashes)


def lease_section(html):
    # 必须锚定 <h2> 标题：探测面板的历史表也有 mono IP 单元格，
    # 且文案里会出现“租约表中可见”，裸查“租约表”会切错区间。
    i = html.find("<h2>租约表</h2>")
    if i < 0:
        i = html.find("租约表")
    j = html.find("<h2>事件记录</h2>", i)
    return html[i:j if j > i else len(html)]


def lease_ips(html):
    return re.findall(r'<td class="mono">(\d+\.\d+\.\d+\.\d+)', lease_section(html))


def lease_clients(html):
    """租约表中 IP -> 终端名（跳过状态 pill 那一格）。"""
    out = {}
    for ip, client in re.findall(
            r'<td class="mono">(\d+\.\d+\.\d+\.\d+).*?<td>([A-Za-z0-9_\-一-鿿]+)</td>',
            lease_section(html), re.S):
        out.setdefault(ip, client)
    return out


def reset_pool(size="8", lease="600"):
    post_form("/reset")
    flashes, _ = post_form("/pool", pool_start="192.0.2.1", pool_size=size,
                           lease_seconds=lease)
    return flashes


def find_session(payload, sid):
    for p in payload["probes"]:
        if p["id"] == sid:
            return p
    raise AssertionError("session %s not in /probe/list" % sid)


def scenario_switch_concurrency_duplicate():
    print("\n=== 场景 1：换址 + 等待期间其他终端申请 + 迟到/重复回报 ===")
    reset_pool()

    status, j = post_json("/probe/start", client="probe-a")
    check("start HTTP 200", status == 200 and j.get("ok"), str(j)[:200])
    p = j["session"]
    sid, t1 = p["id"], p["current_token"]
    check("自动选出首个候选 192.0.2.1 且在探测中",
          p["state"] == "probing" and p["current_ip_text"] == "192.0.2.1"
          and t1 == "%s-probe-1" % sid, "%s %s" % (p["state"], p["current_ip_text"]))

    # 等待回报期间，另一个终端对“别的地址”完成申请 + 确认
    flashes, _ = post_form("/device/apply", client="other-term", ip="192.0.2.5")
    check("等待期间其他终端申请 .5 成功",
          any(c == "ok" and "邀约" in m for c, m in flashes), flash_text(flashes))
    flashes, _ = post_form("/device/confirm", client="other-term", ip="192.0.2.5")
    check("等待期间其他终端确认 .5 成功",
          any(c == "ok" and "确认成功" in m for c, m in flashes), flash_text(flashes))

    # .1 回报占用 -> 换 .2
    status, j = post_json("/probe/report", id=sid, token=t1, result="occupied")
    p2 = j.get("session", {})
    check(".1 占用后换探 .2",
          j.get("ok") and j.get("advanced") == "probing"
          and p2.get("current_ip_text") == "192.0.2.2", j.get("notice", str(j))[:200])
    t2 = p2.get("current_token", "")

    # 旧 token（.1）的迟到“空闲”回报：必须忽略，当前仍停在 .2
    status, jlate = post_json("/probe/report", id=sid, token=t1, result="idle")
    sl = jlate.get("session", {})
    check("换址后旧 token 的迟到空闲回报被 fencing 忽略",
          jlate.get("stale") is True and sl.get("state") == "probing"
          and sl.get("current_ip_text") == "192.0.2.2"
          and sl.get("current_token") == t2, str(jlate)[:200])

    # .2 超时 -> 换 .3
    status, j = post_json("/probe/report", id=sid, token=t2, result="timeout")
    p3 = j.get("session", {})
    check(".2 超时后换探 .3",
          j.get("advanced") == "probing" and p3.get("current_ip_text") == "192.0.2.3",
          j.get("notice", "")[:200])
    t3 = p3.get("current_token", "")

    # .3 空闲 -> 复核通过 -> 邀约
    status, j = post_json("/probe/report", id=sid, token=t3, result="idle")
    p4 = j.get("session", {})
    check(".3 空闲复核通过并发出邀约",
          j.get("advanced") == "offered" and p4.get("state") == "offered"
          and p4.get("offer_ip_text") == "192.0.2.3"
          and p4.get("current_token") == "", j.get("notice", "")[:200])

    # 赢的那一轮重复回报两次：都必须 stale，且 .3 租约表只有一行
    for i in (1, 2):
        status, jdup = post_json("/probe/report", id=sid, token=t3, result="idle")
        check("第 %d 次重复发送获胜空闲回报被忽略" % i,
              jdup.get("stale") is True and jdup["session"]["state"] == "offered",
              str(jdup)[:160])
    html = get_html()
    rows = lease_ips(html)
    check("租约表中 192.0.2.3 只有一行（没有多发邀约）",
          rows.count("192.0.2.3") == 1, "rows=%s" % rows)
    clients = lease_clients(html)
    check("租约表归属正确：.3=probe-a（邀约）、.5=other-term（已确认），.1/.2 无租约",
          clients.get("192.0.2.3") == "probe-a"
          and clients.get("192.0.2.5") == "other-term"
          and "192.0.2.1" not in clients and "192.0.2.2" not in clients,
          "clients=%s rows=%s" % (clients, rows))

    # 既有确认流程把探测邀约转成有效租约
    flashes, _ = post_form("/device/confirm", client="probe-a", ip="192.0.2.3")
    check("探测邀约可经既有确认流程转正",
          any(c == "ok" and "确认成功" in m for c, m in flashes), flash_text(flashes))
    plist = get_json("/probe/list")
    ps = find_session(plist, sid)
    check("会话视图反映邀约已确认生效", ps["offer_status"] == "active",
          "offer_status=%s" % ps.get("offer_status"))
    check("有效回报历史为 3 条（占用/超时/空闲），stale 不计入",
          len(ps["history"]) == 3, "history=%d" % len(ps["history"]))

    html = get_html()
    check("事件记录留下旧 token 忽略痕迹（含申请号与“忽略”）",
          sid in html and "忽略" in html and "旧探测" in html,
          "event log missing stale audit")


def scenario_reserve_and_retire_during_wait():
    print("\n=== 场景 2：探测期间网管预留待测地址 / 登记退池 ===")
    reset_pool()

    # 2a：等待期间预留 .1，空闲回报复核失败 -> 换 .2 -> .2 空闲发邀约
    status, j = post_json("/probe/start", client="probe-res")
    sid, t1 = j["session"]["id"], j["session"]["current_token"]
    flashes, _ = post_form("/reserve", ip="192.0.2.1", client="static-admin")
    check("探测等待中网管预留 .1 成功",
          any(c == "ok" and "预留已登记" in m for c, m in flashes), flash_text(flashes))

    status, j = post_json("/probe/report", id=sid, token=t1, result="idle")
    s = j.get("session", {})
    check("空闲回报撞上探测期间新增预留：复核拦截并换探 .2",
          j.get("advanced") == "probing" and s.get("current_ip_text") == "192.0.2.2"
          and "预留" in j.get("notice", ""), j.get("notice", "")[:220])
    html = get_html()
    check("被预留的 .1 没有产生租约行", "192.0.2.1" not in lease_ips(html),
          "rows=%s" % lease_ips(html))

    t2 = s["current_token"]
    status, j = post_json("/probe/report", id=sid, token=t2, result="idle")
    check(".2 复核通过发出邀约",
          j.get("advanced") == "offered"
          and j["session"].get("offer_ip_text") == "192.0.2.2",
          j.get("notice", "")[:200])

    # 2b：先发起探测（.1），等待期间登记覆盖 .1-.2 的退池区间
    reset_pool()
    status, j = post_json("/probe/start", client="probe-ret")
    sid2, t1b = j["session"]["id"], j["session"]["current_token"]
    future = time.strftime("%Y-%m-%dT%H:%M:%S",
                           time.localtime(time.time() + 3600))
    flashes, html = post_form("/retire/plan", retire_start="192.0.2.1",
                              retire_end="192.0.2.2", handover=future)
    check("探测等待中登记退池区间 .1-.2 成功",
          any(c == "ok" and "退池已生效" in m for c, m in flashes), flash_text(flashes))

    status, j = post_json("/probe/report", id=sid2, token=t1b, result="idle")
    s2 = j.get("session", {})
    check("空闲回报撞上刚登记的退池区间：拦截并跳过整个区间改探 .3",
          j.get("advanced") == "probing" and s2.get("current_ip_text") == "192.0.2.3"
          and "退池" in j.get("notice", ""), j.get("notice", "")[:220])
    t3 = s2["current_token"]
    status, j = post_json("/probe/report", id=sid2, token=t3, result="idle")
    check("区间外 .3 复核通过发出邀约",
          j.get("advanced") == "offered"
          and j["session"].get("offer_ip_text") == "192.0.2.3",
          j.get("notice", "")[:200])


def scenario_end_and_exhaustion():
    print("\n=== 场景 3：结束申请后旧回报 / 候选耗尽原因 ===")
    reset_pool()

    status, j = post_json("/probe/start", client="probe-end")
    sid, t1 = j["session"]["id"], j["session"]["current_token"]
    status, jend = post_json("/probe/end", id=sid)
    check("结束申请返回 ended", jend.get("ok") and jend["session"]["state"] == "ended",
          str(jend)[:200])
    status, jrep = post_json("/probe/report", id=sid, token=t1, result="idle")
    check("结束后的旧 token 空闲回报被忽略且不发邀约",
          jrep.get("stale") is True and jrep["session"]["state"] == "ended",
          str(jrep)[:160])
    html = get_html()
    check("结束场景下 .1 无租约行", "192.0.2.1" not in lease_ips(html),
          "rows=%s" % lease_ips(html))

    # 池只有 3 个地址：全部占用后必须 failed 并说明原因
    reset_pool(size="3")
    status, j = post_json("/probe/start", client="probe-all")
    sid = j["session"]["id"]
    tok = j["session"]["current_token"]
    for expect in ("192.0.2.2", "192.0.2.3"):
        status, j = post_json("/probe/report", id=sid, token=tok, result="occupied")
        tok = j["session"]["current_token"]
        check("占用后改探 %s" % expect,
              j["session"].get("current_ip_text") == expect,
              j.get("notice", "")[:160])
    last_token = tok
    status, j = post_json("/probe/report", id=sid, token=last_token, result="occupied")
    s = j["session"]
    check("三个候选都占用后会话 failed", s["state"] == "failed"
          and s["current_ip"] is None and s["current_token"] == "",
          "state=%s" % s["state"])
    reason = s.get("reason", "")
    check("失败原因列出全部地址与每地址一次的约束",
          all(x in reason for x in ("192.0.2.1", "192.0.2.2", "192.0.2.3"))
          and "最多探测一次" in reason, reason[:260])
    plist = get_json("/probe/list")
    ps = find_session(plist, sid)
    check("视图 tried 恰为三个地址且无重复",
          ps["tried_text"] == ["192.0.2.1", "192.0.2.2", "192.0.2.3"],
          str(ps["tried_text"]))
    status, jafter = post_json("/probe/report", id=sid, token=last_token,
                               result="occupied")
    check("终态后再发回报仍被忽略", jafter.get("stale") is True, str(jafter)[:160])


def scenario_nojs_form_path_and_page():
    print("\n=== 场景 4：无 JS 表单 PRG 路径 + 网页渲染核对 ===")
    reset_pool(size="4")
    flashes, html = post_form("/probe/start", client="probe-form")
    check("表单发起探测后 PRG 回到首页并提示",
          any(c == "ok" and "P-0001" in m and "192.0.2.1" in m
              for c, m in flashes), flash_text(flashes))
    check("网页包含探测面板与三个回报按钮",
          "探测后申请" in html and "模拟回报：空闲" in html
          and "模拟回报：占用" in html and "模拟回报：超时" in html)
    m = re.search(r'<input type="hidden" name="token" value="(P-0001-probe-1)">', html)
    check("页面渲染出当前轮 fencing token", m is not None, "token input not found")
    token = m.group(1) if m else ""
    flashes, html = post_form("/probe/report", id="P-0001", token=token,
                              result="occupied")
    check("表单回报占用后整页显示改探 .2",
          any(c == "ok" and "改探下一候选 192.0.2.2" in m for c, m in flashes),
          flash_text(flashes))
    check("整页片段中新 token 为 P-0001-probe-2",
          'name="token" value="P-0001-probe-2"' in html)


def main():
    print("探测后申请 HTTP 实测：%s" % BASE)
    try:
        get_html()
    except Exception as exc:  # noqa: BLE001
        print("无法连接服务 %s：%s" % (BASE, exc))
        return 2
    scenario_switch_concurrency_duplicate()
    scenario_reserve_and_retire_during_wait()
    scenario_end_and_exhaustion()
    scenario_nojs_form_path_and_page()

    print("\n" + "=" * 64)
    print("检查 %d 项，失败 %d 项" % (CHECKS, len(FAILURES)))
    if FAILURES:
        print("失败项：%s" % "；".join(FAILURES))
        return 1
    print("全部通过：换址、探测期间预留/退池、迟到与重复回报 fencing、耗尽原因、"
          "无 JS 表单路径均符合预期。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
