"""退池演练 Web 界面（Flask）。"""
import os

from flask import (Flask, flash, jsonify, redirect, render_template, request,
                   url_for)

import store as domain
from store import RuleError

app = Flask(__name__)
app.secret_key = os.environ.get("DRILL_SECRET", "retire-drill-demo")

DB_PATH = os.environ.get("DRILL_DB", os.path.join(os.path.dirname(__file__), "data", "drill.db"))
os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
STORE = domain.Store(DB_PATH)


def page_context():
    st = STORE.state()
    can_handover, handover_note, blockers = STORE.handover_status()
    return dict(
        st=st,
        leases=STORE.leases(),
        reservations=STORE.reservations(),
        occupied=STORE.occupied_in_retire_range(),
        can_handover=can_handover,
        handover_note=handover_note,
        blockers=blockers,
        events=STORE.events(),
        probes=STORE.probe_sessions(),
    )


@app.get("/")
def index():
    return render_template("index.html", **page_context())


def _probe_fragment():
    """探测面板片段：JS 拿到 JSON 后就地替换，无 JS 时整页 PRG 也能用。"""
    return render_template("_probe_list.html", probes=STORE.probe_sessions())


def _probe_wants_json():
    return (request.headers.get("X-Probe-Json") == "1"
            or request.headers.get("X-Requested-With") == "fetch"
            or request.form.get("format") == "json"
            or request.args.get("format") == "json"
            or request.accept_mimetypes.best == "application/json")


def _probe_json(payload, status=200):
    payload["html"] = _probe_fragment()
    return jsonify(payload), status


def _run(action, ok_msg=None):
    """执行一个可能抛 RuleError 的动作并回到首页。"""
    try:
        result = action()
        if isinstance(result, dict) and result.get("message"):
            flash(result["message"], "ok" if result.get("ok") else "warn")
        elif ok_msg:
            flash(ok_msg, "ok")
    except RuleError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.post("/pool")
def set_pool():
    return _run(lambda: STORE.configure_pool(
        request.form.get("pool_start", ""),
        request.form.get("pool_size", ""),
        request.form.get("lease_seconds", "")), "地址池已更新")


@app.post("/tick")
def tick():
    def act():
        new = STORE.tick(request.form.get("seconds", ""))
        return {"ok": True, "message": "演练时钟推进到 %s" % domain.from_epoch(new)}
    return _run(act)


@app.post("/reserve")
def reserve():
    return _run(lambda: STORE.reserve(
        request.form.get("ip", ""), request.form.get("client", "")), "预留已登记")


@app.post("/unreserve")
def unreserve():
    return _run(lambda: STORE.unreserve(request.form.get("ip", "")), "预留已取消")


@app.post("/retire/plan")
def plan_retire():
    def act():
        STORE.plan_retire(request.form.get("retire_start", ""),
                          request.form.get("retire_end", ""),
                          request.form.get("handover", ""))
        return {"ok": True, "message": "退池已生效：区间内停止分配，续租以交接时刻为上限"}
    return _run(act)


@app.post("/retire/handover")
def execute_handover():
    def act():
        rr = STORE.execute_handover()
        return {"ok": True, "message": "交接完成：%s - %s 已交给静态设备"
                % (domain.fmt_ipv4(rr["start"]), domain.fmt_ipv4(rr["end"]))}
    return _run(act)


@app.post("/device/apply")
def device_apply():
    return _run(lambda: STORE.apply(request.form.get("client", ""),
                                    request.form.get("ip", "")))


@app.post("/device/confirm")
def device_confirm():
    return _run(lambda: STORE.confirm(request.form.get("client", ""),
                                      request.form.get("ip", "")))


@app.post("/device/renew")
def device_renew():
    return _run(lambda: STORE.renew(request.form.get("client", ""),
                                    request.form.get("ip", "")))


@app.post("/device/release")
def device_release():
    return _run(lambda: STORE.release(request.form.get("client", ""),
                                      request.form.get("ip", "")))


@app.post("/device/auto")
def device_auto():
    kind = request.form.get("kind", "apply")
    client = request.form.get("client", "")
    actions = {
        "apply": lambda: STORE.apply(client, ""),
        "renew": lambda: STORE.auto_renew(client),
        "release": lambda: STORE.auto_release(client),
    }
    if kind not in actions:
        flash("未知的自动动作", "error")
        return redirect(url_for("index"))
    return _run(actions[kind])


@app.post("/reset")
def reset():
    """清空演练数据并重建（演示用）。"""
    STORE.reset()
    flash("演练数据已重置", "ok")
    return redirect(url_for("index"))


# ---------------------------------------------------------------- 探测后申请
@app.get("/probe/list")
def probe_list_json():
    """探测会话的 JSON 视图，供演示脚本 / 外部核对。"""
    return jsonify({"probes": STORE.probe_sessions()})


@app.post("/probe/start")
def probe_start():
    client = request.form.get("client", "")
    if _probe_wants_json():
        try:
            session = STORE.probe_start(client)
        except RuleError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400
        notice = ("探测申请 %s 已建立：自动选出待测地址 %s，等待模拟回报。"
                  % (session["id"], session["current_ip_text"])) \
            if session["state"] == domain.PROBE_PROBING else session["reason"]
        return _probe_json({"ok": True, "session": session, "notice": notice})

    def act():
        session = STORE.probe_start(client)
        return {"ok": session["state"] == domain.PROBE_PROBING,
                "message": ("探测申请 %s：待测地址 %s"
                            % (session["id"], session["current_ip_text"]))
                           if session["state"] == domain.PROBE_PROBING
                           else session["reason"]}
    return _run(act)


@app.post("/probe/report")
def probe_report():
    sid = request.form.get("id", "")
    token = request.form.get("token", "")
    result = request.form.get("result", "")
    if _probe_wants_json():
        try:
            out = STORE.probe_report(sid, token, result)
        except RuleError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400
        out["ok"] = True
        return _probe_json(out)

    def act():
        out = STORE.probe_report(sid, token, result)
        return {"ok": not out["stale"], "message": out["notice"]}
    return _run(act)


@app.post("/probe/end")
def probe_end():
    sid = request.form.get("id", "")
    if _probe_wants_json():
        try:
            out = STORE.probe_end(sid)
        except RuleError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400
        out["ok"] = True
        return _probe_json(out)

    def act():
        out = STORE.probe_end(sid)
        return {"ok": True, "message": out["notice"]}
    return _run(act)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            debug=False, threaded=True)
