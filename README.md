# IPv4 地址池退池演练

用 Flask + SQLite 模拟机房从 DHCP 池中腾出一段 IPv4 地址交给静态设备：
一个地址池、一个退池区间、一个可推进的演练时钟；并在模拟终端上提供
**“探测后申请”**入口：先自动选出待测地址、模拟回报空闲 / 占用 / 超时，
空闲回报经当时状态复核通过后才发邀约，全过程带 token fencing，
迟到 / 重复的旧探测回报不会推进申请或多发邀约。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据存放在 Docker 卷 `drill-data`（`/data/drill.db`），`docker compose down -v`
可连数据一起清掉。本地没有 Docker 时：

```bash
pip install -r requirements.txt
DRILL_DB=./data/drill.db python app.py     # http://localhost:8000
```

## 页面与操作

| 区域 | 作用 |
| --- | --- |
| 当前状态 | 地址池、演练时钟、退池区间与交接时刻；交接检查横幅 |
| 1 | 设置地址池（起始地址 / 大小 / 租期秒数），推进演练时钟 |
| 2 | 登记退池区间与交接时刻；为静态设备预留地址 |
| 3 | 模拟终端：申请（Offer）、确认、续租、释放；也可按终端名自动操作 |
| 5 | **探测后申请**：发起后网页显示自动选出的待测地址；三个按钮模拟回报**空闲 / 占用 / 超时**；可重放上一回报（验证迟到 / 重复忽略）、结束申请；邀约可一键确认 |
| 4 | 区间内占用（阻塞交接的租约 / 邀约）与区间内预留 |
| 租约表 | 所有地址的租约状态（有效 / 邀约 / 已到期 / 退池后持有） |
| 事件记录 | 时间线，所有规则判定都会留痕 |

## 规则实现

模型在 `store.py`，Web 层在 `app.py`，模板 `templates/index.html`。

* **登记退池**（`plan_retire`）：校验区间在池内、交接时刻晚于演练时钟；
  若区间内存在 `state='active'` 且 `expires_at > 交接时刻` 的租约，列出这些
  地址与到期时间并抛 `RuleError`，**整个事务回滚**，租约与预留在库中不变。
  登记成功后，退池立即生效（`retire_state='effective'`）。
* **退池生效后**：
  * 区间内 `reserve` 被拒（不再预留）；
  * 区间内 `apply` 被拒（不再分配新地址）；
  * 区间内 `confirm` 一律返回 `confirm_retired`，包括此前的预留
    （旧预留不可确认，网页标记“已失效”）；
  * 既有租约保留，`renew` 允许但 `expires_at` 被压到交接时刻
    （`renew_capped`）；租约本身到期时间不会被缩短；
  * 区间外（池内但在退池区间外）的申请 / 确认 / 续租 / 释放完全照常。
* **交接**（`execute_handover`）：要求演练时钟 ≥ 交接时刻，且区间内没有
  未到期租约 / 邀约（`occupied_in_retire_range`），否则列出阻塞地址并拒绝。
  网页上的“完成交接”按钮只在 `handover_status()` 判定可交接时启用。
* **并发**：每个写操作都在 `BEGIN IMMEDIATE` 事务内完成读-判-写，SQLite
  串行化写者。确认 / 续租 / 释放与登记退池、完成交接交错时，后提交的一方
  看到的是先提交者已落库的状态，因此不会出现“同时既交接成功又产生区间内新
  租约”的结果；`tests/test_rules.py` 里用双线程 + Barrier 反复压测了这几组
  交错。

### 探测后申请（probe-then-apply，本次新增）

模型在 `store.py` 的 `probe_sessions` 表与 `Store.probe_*` 方法，Web 路由在
`app.py` 的 `/probe/start`、`/probe/report`、`/probe/end`、`/probe/list`
（JSON，同时保留无 JS 的表单 PRG 路径），面板片段在 `templates/_probe_list.html`，
主页 `templates/index.html` 第 5 区用原生 fetch 就地刷新片段。

* **选候选**（`probe_start` / `_probe_candidates`）：按地址顺序扫描当前地址池，
  跳过退池区间、有未过期租约 / 邀约的地址、有预留的地址和本申请 `tried`
  集合，取第一个作为 `current_ip` 显示为“待测地址”。探测**只写会话行、不写
  租约**，等待回报期间不持有事务或锁，所以其他终端对别的地址的申请 / 确认
  照常完成，网管也能同时预留该地址或登记覆盖它的退池区间。
* **回报处理**（`probe_report`）：
  * `occupied` / `timeout`：记事件，把当前地址加入 `tried`，调用
    `_probe_advance` 轮换到下一个候选（token 轮次 +1）。
  * `idle`：在**回报处理时刻**的 `BEGIN IMMEDIATE` 事务里执行
    `_probe_recheck`，重新核对：地址是否仍在当前池内、是否落入退池区间、
    是否已有未过期租约 / 邀约（含等待期间别的终端拿下同一地址）、是否已有
    预留。全部通过才用与普通 `apply` 相同的占位逻辑发邀约
    （`leases` 行 `state='offered'`、备注“探测后申请”、占位
    `min(租期,300)` 秒），会话转 `offered`，之后可走既有 `/device/confirm`
    转正；任一核对不通过则该候选计入 `tried` 并改探下一候选，通知里写明
    拦截原因（如“已被网管预留（static-admin）”“已落入退池区间”）。
  * 没有下一候选时会话转 `failed`，`reason` 逐条列出已试地址与回报经过、
    每地址最多一次的约束以及被账册排除的其余地址，网页黄色横幅展示原因。
* **fencing（迟到 / 重复回报）**：每轮探测有独立 token
  （`<会话号>-probe-<轮次>`，如 `P-0001-probe-3`），会话行只保存
  `current_token`。换址即轮换 token；发邀约 / 失败 / 结束时清空 token 并
  进入终态。回报到达时只有 `state='probing'` 且 token 与当前 token 完全一致
  才推进；否则判为 `stale`：向事件记录写一条“忽略……旧探测或重复/迟到回报”
  （并按 token 从 history 反查旧探测地址），**不改动会话、不写租约、不发
  邀约**。因此：换址后重放旧 token、获胜轮重复提交、结束后再回报、终态后
  再回报，都只会留下忽略痕迹。
* **并发压测**：`tests/test_probe.py::ProbeReserveRace` 用双线程 + Barrier
  跑 20 轮“空闲回报处理 vs 网管预留待测地址”：回报事务先提交则复核通过并
  产生邀约，预留随后因“正被占用”被拒；预留先提交则空闲复核被预留拦截并
  换址。两种结局都断言“同一地址不可能同时存在预留与邀约 / 租约”。
* **重置**：`/reset` 与 `Store.reset()` 同时清空 `probe_sessions`。

### 时间与租约模型

* 所有时间以整数秒存储；演练时钟 `config.clock`，只能向前推进。
* 申请产生 offer，占位 `min(租期, 300)` 秒；推进时钟会清除过期 offer。
* 确认把 offer 转成有效租约，到期时刻 = 当前时钟 + 租期。
* 续租把到期时刻推到 当前时钟 + 租期（退池区间内不超过交接时刻）。
* 释放删除租约；已到期的租约也视为不再占用，可直接交接。

## 测试

```bash
python -m unittest discover -s tests -v            # 40 个用例（退池规则 23 + 探测状态机 17）
python tests/http_demo.py http://127.0.0.1:8000       # 对运行中的服务走一遍退池页面流程
python tests/probe_http_demo.py http://127.0.0.1:8000  # 探测后申请端到端实测（37 项断言）
```

`tests/test_probe.py` 覆盖：自动选候选、占用 / 超时 / 空闲链路、重复获胜回报
幂等（邀约事件只 1 条）、换址后旧 token 迟到回报、探测期间预留 / 登记退池 /
他终端抢同一地址、等待期间他终端申请别的地址、改池后候选出池、耗尽原因、
结束 fencing、未知会话 / 非法回报、重置清理、两个会话互不干扰，以及 20 轮
“空闲回报 vs 预留”并发交错。`tests/probe_http_demo.py` 对真实 HTTP 服务
（JSON 接口 + 无 JS 表单 PRG 两条路径）断言换址、探测期间预留与退池、
迟到 / 重复回报、耗尽原因与页面渲染，任一断言失败以非零码退出。

## 实测结果（2026-12-02，本次交付核对）

本机环境：Python 3.11.2，无 `pip` / `ensurepip`、无 Docker CLI 与守护进程；
为做真实 HTTP 实测，从 PyPI 下载 Flask 3.1.3 及其依赖 wheel 解压到
`/tmp/pydl/vendor`（与 `requirements.txt` 同一 Flask 版本），以
`PYTHONPATH=/tmp/pydl/vendor DRILL_DB=/tmp/pydl/<fresh>.db PORT=8000
python3 /workspace/app.py` 启动服务（`app.run(..., threaded=True)`）。
`store.py` / `tests/test_probe.py` 只用标准库，不依赖 Flask。最后一次改动
（给回报历史补“去向”说明）后已按同样方式整体复跑。

* **单元测试 40/40 通过**：`python3 -m unittest discover -s tests -v`
  输出 `Ran 40 tests ... OK`（最后一次 `Ran 40 tests in 3.438s`；原退池
  规则 23 个 + 新增探测状态机 17 个）；不带 vendor 的纯标准库运行同样
  40/40。新增并发用例 `test_idle_report_races_reserve_during_wait` 内部
  20 轮交错全部满足“预留与邀约不可同时存在”的不变量；原有 4 组并发压测
  （20–25 轮）保持通过。
* **探测端到端 37/37 断言通过**：`python3 -I tests/probe_http_demo.py
  http://127.0.0.1:8000` 退出码 0，结尾 `检查 37 项，失败 0 项`。任务点名的
  三个必测项实测轨迹：
  * **换址**：默认池 192.0.2.1/8，`probe-a` 首测自动选中 `192.0.2.1`
    （token `P-0001-probe-1`）；回报“占用”→ 自动改探 `192.0.2.2`
    （token 轮换为 `-probe-2`）；回报“超时”→ `192.0.2.3`；回报“空闲”→
    当时复核通过，对 `.3` 发出邀约（租约表仅一行、归属 `probe-a`，备注
    “探测后申请”），随后经 `/device/confirm` 确认，`/probe/list` 中
    `offer_status=active`。
  * **探测期间预留 / 登记退池**：探测 `.1` 等待中，先 `/reserve` 预留
    `192.0.2.1`（static-admin），再回空闲 → 复核返回“已被网管预留”，
    拦截并改探 `.2`，`.1` 无租约行；`.2` 空闲复核通过发邀约。另一轮中
    探测 `.1` 等待时登记退池区间 `192.0.2.1–.2`（交接时刻 +1h，登记成功），
    空闲回报被“已落入退池区间”拦截，候选选择跳过整段、直接改探 `.3` 并发邀约。
    同一等待窗口内，另一终端 `other-term` 对 `192.0.2.5` 的申请 + 确认
    全部成功，与探测会话互不阻塞。
  * **重复 / 迟到回报**：`.3` 获胜的 token 再重复提交两次，均返回
    `stale=true`，会话历史仍为 3 条有效回报，租约表 `.3` 始终只有一行
    （邀约事件计数为 1 的断言在单元测试中同样覆盖）；换址到 `.2` 后用
    `.1` 的旧 token 补报“空闲”，被判 stale，会话仍停在 `.2`、未给 `.1`
    发邀约；`/probe/end` 结束后再用原 token 报空闲也被忽略。服务端事件
    记录可见逐条“忽略……旧探测或重复/迟到回报”审计行。
  * **耗尽与页面路径**：池缩到 3 个地址，三次占用后会话 `failed`，原因
    文本列出 `192.0.2.1/.2/.3` 与“最多探测一次”，`tried_text` 恰为三个
    地址；终态后再回报仍 stale。无 JS 的普通表单 POST（不发 JSON 头）走
    PRG：发起后首页渲染出探测卡片与当前 token，回报占用后整页显示
    “改探下一候选 192.0.2.2”和新 token `P-0001-probe-2`；首页包含三个
    回报按钮与“5. 探测后申请”面板。
* **原有流程回归**：对同一服务运行 `python3 -I tests/http_demo.py
  http://127.0.0.1:8000`，全部步骤符合预期：过短交接时刻的退池被拒并列出
  `192.0.2.5`、推进时钟后登记成功、旧预留确认返回 `confirm_retired`、
  区间外申请 / 确认 / 续租成功、到点交接成功、页面显示“已交接 / 旧预留
  已失效”，并发“区间外续租 + 推进时钟”两路请求均成功；退出码 0。
* **服务端核对**：两轮实测期间后台日志无 `Traceback`、无 HTTP 5xx；
  23 次 `POST /probe/*` 全部为 200（JSON）或 302（表单 PRG）。
* 原有退池规则的 23 个用例（含 4 组各 20–25 轮的并发交错压测）在改动后
  全部保持通过，覆盖范围见 `tests/test_rules.py` 的模块说明与断言。

## 未完成项 / 已知限制

* **Docker Compose 未在本机实跑**：交付环境里没有 `docker` / `docker compose`
   CLI，也没有 `/var/run/docker.sock` 或任何容器运行时（仅有基础镜像遗留的
  `docker-entrypoint.sh`），且当前用户非 root、无 sudo。`docker-compose.yml`、
  `Dockerfile`（python:3.12-slim + `Flask==3.1.3`，`COPY templates ./templates`
  会一并带上新增的 `_probe_list.html`）保持原样、与新增代码兼容，但
  `docker compose up --build` 仍建议在有 Docker 的机器上按 README 开头跑一次
  做最终确认。
* **本机无 pip / ensurepip**：HTTP 实测时是从 PyPI 下载 Flask 3.1.3 及
  Werkzeug / Jinja2 / MarkupSafe / itsdangerous / click / blinker 的官方 wheel
  解压到独立目录、用 `PYTHONPATH` 引入运行的（与镜像 `requirements.txt` 同一
  Flask 版本，服务与全部 HTTP 断言均通过）；镜像内 `pip install --no-cache-dir
  -r requirements.txt` 这一步未在本机执行。
* **前端 JS 未在真实浏览器里点测**：环境没有浏览器 / 无头浏览器；新增的
  fetch 片段替换逻辑是原生 JS，其请求 / 响应契约已由 `tests/probe_http_demo.py`
  对真实服务覆盖（JSON 接口返回的 `html` 片段在每种会话状态下都成功渲染），
  无 JS 的表单 PRG 路径也单独断言通过；但按钮在浏览器中的实际点击观感未录屏。
* 探测回报是**人工注入的模拟信号**：`occupied` / `timeout` 只记录在会话
  `history` 与事件流中，不会把“静态设备占用”写成租约或全局屏蔽地址；同一申请
  的 `tried` 仅约束本会话（符合“同一申请最多探测每个地址一次”）。多个探测
  会话互不互斥，可能选中同一候选，后处理的一方会在空闲复核时看到先到者发出
  的邀约而换址——这正是复核要处理的交错。
* 只支持一个地址池、一个退池区间（按要求）；退池登记后不能取消，
  需要重来只能“清空并重置”（重置会同时清空探测会话）。
* 演练时钟与真实时间无关，租约到期不会自动清理 `active` 行（只在查询时
  按 `expires_at` 判断），仅 offer 会在推进时钟时删除；探测邀约复用同一机制。
* 未做鉴权、CSRF 与多用户隔离；SQLite 单写者（写事务串行 + busy_timeout），
  适合演示而非生产负载。Flask 开发服务器已开 `threaded=True` 以支持演示时
  多终端 / 多标签并发操作。
