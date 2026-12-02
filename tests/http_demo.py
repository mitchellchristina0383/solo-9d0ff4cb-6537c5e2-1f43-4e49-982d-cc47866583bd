"""通过 HTTP 演示退池流程，供人工验收与记录实测结果。

用法：先启动服务（python app.py），再执行
    python tests/http_demo.py http://127.0.0.1:8000
"""
import http.cookiejar
import re
import sys
import threading
import time
import urllib.parse
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

# flash 消息依赖会话 cookie；单线程顺序演示共用一个 opener
JAR = http.cookiejar.CookieJar()
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(JAR))


def post(path, **data):
    req = urllib.request.Request(
        BASE + path, data=urllib.parse.urlencode(data).encode(), method="POST")
    html = OPENER.open(req, timeout=30).read().decode()
    return re.findall(r'<div class="flash (\w+)">(.*?)</div>', html, re.S), html


def get():
    return OPENER.open(BASE + "/", timeout=30).read().decode()


def clock_text(html):
    m = re.search(r'演练时钟<br><b class="mono">([^<]+)</b>', html)
    return m.group(1)


def epoch(text):
    return int(time.mktime(time.strptime(text, "%Y-%m-%dT%H:%M:%S")))


def show(title, result):
    print("[%s] %s" % (title, result))


def main():
    show("reset", post("/reset")[0])
    show("pool", post("/pool", pool_start="192.0.2.1", pool_size="12",
                      lease_seconds="600")[0])
    show("apply 5", post("/device/apply", client="dev-a", ip="192.0.2.5")[0])
    show("confirm 5", post("/device/confirm", client="dev-a", ip="192.0.2.5")[0])
    show("reserve 7", post("/reserve", ip="192.0.2.7", client="static-7")[0])

    now = epoch(clock_text(get()))
    # 租约 600 秒后到期，交接时刻取 60 秒 -> 应被拒并列出 192.0.2.5
    show("plan(too early handover)",
         post("/retire/plan", retire_start="192.0.2.4", retire_end="192.0.2.8",
              handover=time.strftime("%Y-%m-%dT%H:%M:%S",
                                     time.localtime(now + 60)))[0])

    show("tick 700", post("/tick", seconds="700")[0])
    now = epoch(clock_text(get()))
    show("plan(ok)",
         post("/retire/plan", retire_start="192.0.2.4", retire_end="192.0.2.8",
              handover=time.strftime("%Y-%m-%dT%H:%M:%S",
                                     time.localtime(now + 60)))[0])
    show("old reservation confirm",
         post("/device/confirm", client="static-7", ip="192.0.2.7")[0])
    show("outside apply", post("/device/apply", client="out", ip="192.0.2.1")[0])
    show("outside confirm", post("/device/confirm", client="out", ip="192.0.2.1")[0])
    show("outside renew", post("/device/renew", client="out", ip="192.0.2.1")[0])
    show("handover before clock", post("/retire/handover")[0])
    show("tick 60", post("/tick", seconds="60")[0])
    show("handover", post("/retire/handover")[0])
    html = get()
    print("[page] 已交接:", "已交接" in html,
          "| 旧预留已失效:", "已失效" in html)

    # 并发：区间外续租 vs 已完成的交接（不应互相破坏）
    results = []

    def renew_loop():
        results.append(post("/device/renew", client="out", ip="192.0.2.1")[0])

    def tick_loop():
        results.append(post("/tick", seconds="10")[0])

    ts = [threading.Thread(target=renew_loop), threading.Thread(target=tick_loop)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    show("concurrent outside renew + tick", results)


if __name__ == "__main__":
    main()
