# 灰度升档演练（Flask + SQLite 单服务）

模拟灰度发布场景：候选版按分钟上报请求数/失败数，升档时按整段窗口合计核算错误率；
迟到的监控补报/更正可能让当前档依据时段超限或变成零请求，系统据此回退，
回退后新请求只走稳定版，直到重新升档成功。

同时提供“值班员诊断包下载”演练：两个本地应答服务各提供一份 8 MiB 样例并支持
HTTP Range；网关按当前档选首个源站、边收边发，候选版断流时在**同一下载响应**里
凭强 ETag 与文件总长校验后向稳定版续发，字节不重不漏。

## 架构（单服务）

```
浏览器页面
   │  HTTP（/ramp、/correct、/trial、/diagnostic/*）
   ▼
Flask 应用（app/web.py）
   ├── 业务逻辑 app/services.py（升档核算 / 补报更正 / 回退）
   ├── SQLite（app/db.py）
   │     ├── minute_metrics   UTC 分钟明细（主键 minute，支持全年 527040 分钟）
   │     ├── daily_summary    按“天”的汇总组（一天一组，全年最多 366 组）
   │     ├── tier_state       当前档位（单行；active=0 即原档/回退态）
   │     └── action_log       升档/更正动作与核对计数
   ├── 诊断包网关 app/download.py（按档选源 / 边收边发 / 断流同响应接续 / 资源约束）
   └── 网关 app/gateway.py
         ├── 本地应答服务 stable   （127.0.0.1:18081，版本 stable-v1，/sample.bin）
         └── 本地应答服务 candidate（127.0.0.1:18082，版本 candidate-v2，/sample.bin）
```

两个应答服务是同进程内独立端口的真实 HTTP 服务；“试请求”由网关按已提交的
分流比例（基点整数，1bp=0.01%）转发，页面显示实际应答的版本。
诊断包下载则由 `app/download.py` 的下载会话在两个应答服务之间选源与接续。


## 关键规则与实现位置

| 需求 | 实现 |
| --- | --- |
| UTC 分钟补报/更正候选版请求数、失败数 | `services.submit_correction`，分钟表 upsert |
| 升档填分流比例、错误率上限，同年起止分钟（含两端） | `services.submit_ramp` + `timeutil` 校验 |
| 按整段请求/失败合计核算 | `services.window_totals`（只做 SUM/COUNT 聚合） |
| 漏报 / 总请求为零 / 超限 → 维持原档并提示原因 | `submit_ramp` 三种 reason，写 `action_log` |
| 一次核对最多 64 组汇总，未命中也计，不查分钟明细 | `submit_correction` 先按天查 `daily_summary`，超 64 组整体拒绝 |
| 更正只读所报分钟旧明细 | 仅对提交的分钟键执行 SELECT + upsert |
| 更正使当前档时段零请求/超限 → 回退，只走稳定版直到重新升档 | `submit_correction` 内档位重估 + `gateway.choose_target` |
| 分钟、汇总、档位一起生效；写入失败沿用最后提交状态 | 单事务 `BEGIN IMMEDIATE`，异常回滚；WAL 持久化，重启读库恢复 |
| 支持全年分钟数据 | 分钟键 TEXT 主键 + day 索引；闰年 527040 分钟，窗口跨度按分钟计算 |
| 页面显示核对查过/更正改过的汇总组数 | 最近更正计数 + 动作日志“核对/改动/未命中”列 |

错误率比较使用整数交叉相乘（`failures*10000 > limit_bp*requests`），
上限边界是“超过才超限”，恰好等于上限不算超限。

## 诊断包下载：断流同响应接续

页面“诊断包下载演练”卡片可直接发起下载、设置候选版断流位置、给稳定版换等长样例，
并展示两侧**实际取正文的请求数**与每笔下载的**接续偏移**。

### 源站能力（app/gateway.py + app/downloadconfig.py）

- 两个应答服务都提供 `GET /sample.bin` 的 8 MiB（`SAMPLE_SIZE`）确定性样例，
  默认两侧是**同一份诊断包**（内容与强 ETag 完全一致）。
- 完整请求回 `200`，带 `Accept-Ranges: bytes`、强 `ETag`（引号标记，非 `W/`）、
  `Content-Length`；`Range` 请求回 `206` 与 `Content-Range`，无法满足回 `416`。
- 候选版按页面设置的“断流位置”应答：**声明完整 Content-Length，但只发送前 N 字节
  就关闭连接**，读取方靠提前 EOF 识别断流（N=0 表示首字节前就断）。
- 稳定版可“换一份等长样例”：长度仍是 8 MiB，但内容与强 ETag 改变，用于演练校验失败。

### 网关下载会话（app/download.py）

| 需求 | 实现 |
| --- | --- |
| 按当前档选首个源站，边收边发 | 升档期首选 candidate、stable 兜底；回退/未升档只走 stable。泵线程边从源站读、边写入溢写缓冲，响应线程边读边发，不整包缓冲 |
| 断流后同响应续发，字节不重不漏 | 候选版在声明长度内 EOF 即判定断流；向 stable 发 `Range: bytes=<缺失偏移>-`，**强 ETag 与文件总长都与原件一致**才从缺失处续发；逐字节拼接，偏移即接续点 |
| 校验失败即中止，浏览器识别不完整 | ETag/总长/Range 起点任一不符抛 `UpstreamValidationError`，停止发数据；响应头已声明完整 `Content-Length`，实发字节更少，连接提前关闭，浏览器判定下载不完整 |
| 每个源站同时最多一条取正文连接 | 每源站一个容量为 1 的信号量 `OriginSlot`（页面显示当前/峰值连接） |
| 一笔停读，另一笔能完成 | 缓冲到高水位（1 MiB）或临时盘预算不足时，泵线程断开当前上游、释放源站信号量，等客户端消费到低水位后用 Range 从断点重连；停读不长期占用源站连接 |
| 每笔内存正文 ≤ 64 KiB | `SpooledFile` 累计 ≤ `MEM_LIMIT`(64 KiB) 只留内存，超出即溢写临时盘且内存清零 |
| 两笔共用临时盘 ≤ 16 MiB | 全局 `DiskBudget`（`GLOBAL_DISK_LIMIT`）按字节申请/归还，页面显示峰值与在用 |
| 结束/断开后清理临时数据 | 响应生成器 `finally` 调 `session.close()` 删临时文件、归还预算；另有守护 reaper 兜底回收 WSGI 服务器未关闭迭代器的孤儿会话 |

> 说明：源站各自的 8 MiB 样例是**静态文件内容缓存**（确定性生成、两侧复用），
> 不属于“每笔下载在网关内存中保留的正文”；网关每笔下载的在途正文仍严格限制在 64 KiB。

### 页面与接口

- `GET /diagnostic/download`：经网关下载，响应头含完整 `Content-Length`、强 `ETag`、
  `X-Gateway-Primary`（首选源站）。
- `POST /diagnostic/cut`：设置候选版断流位置（字节，留空=不断流）。
- `POST /diagnostic/swap-stable`：稳定版换等长样例（ETag 变、长度不变）。
- `POST /diagnostic/reset-stats`：清零两侧取正文计数。
- 首页表格展示每个源站的取正文请求总数（完整 200 / Range 206 分列）、已发字节、
  当前/峰值连接，以及最近下载的接续偏移、各源站取正文次数、状态与临时盘占用。

## 本地运行

需要 Python 3.11+，依赖见 `requirements.txt`：

```bash
pip install -r requirements.txt
python wsgi.py            # http://localhost:8000
# 或 gunicorn（容器内使用）
gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 wsgi:app
```

环境变量：`GRAY_DB_PATH`（默认 ./data/gray.db）、`GRAY_SPOOL_DIR`
（下载临时分片目录，默认 ./data/spool）、`GRAY_STABLE_PORT`、
`GRAY_CANDIDATE_PORT`、`GRAY_SECRET_KEY`。

## Docker Compose

```bash
docker compose up --build
# 打开 http://localhost:8000 ，SQLite 与下载临时分片持久化在 gray-data 卷的 /data
```

> 单容器内同时提供 Web、网关与两个本地应答服务；gunicorn 固定 1 个 worker、
> gthread 多线程，使内存中的两个应答线程与 SQLite/下载状态保持一致，
> 同时保证多笔下载并发（一笔停读不会阻塞另一笔）。

## 测试与演练

```bash
python -m unittest discover -s tests -v   # 46 个用例
python demo.py                            # 升档→迟到更正→回退 的脚本化演练
```

测试覆盖：
- 升档核算（原有）：升档成功与三种拒绝原因、上限边界、跨年/反向窗口、全年分钟跨度、
  补报建组、更正超限/零请求回退、回退后路由只走稳定版、重新升档恢复、
  64 组上限、事务回滚、重启持久化、HTTP 端到端流程。
- 诊断包下载（`tests/test_download.py`，25 个用例）：8 MiB 样例与强 ETag、
  两侧默认同源、Range 206/416/后缀区间、`parse_range` 边界、换样等长异 ETag；
  候选版各断流位置（0/1/非对齐/末字节）下同响应接续且字节不重不漏、
  非零偏移走 Range 206、ETag 不符中止且浏览器收到短于 Content-Length 的响应、
  回退档只走稳定版、页面展示计数与接续偏移；并发停读另一笔可完成、
  慢客户端触发 Range 重连、每源站峰值连接 ≤ 1、临时盘 ≤ 16 MiB、
  每笔内存 ≤ 64 KiB、断开后临时数据清理与控制接口校验。

### 手动自测断流接续与并发停读

1. 打开首页，先完成一次“升档”（让网关首选候选版）。
2. 在“诊断包下载演练”卡片把候选版断流位置设为例如 `1048576`，点击下载：
   应得到完整 8 MiB 文件；最近下载表显示接续偏移 `1048576`、
   candidate 与 stable 各 1 次取正文。
3. 点击“给稳定版换等长样例”后再下载：下载在 1 MiB 处中止，
   浏览器提示下载不完整，状态为“校验失败/中止”。
4. 并发：用两个终端同时 `curl -O http://localhost:8000/diagnostic/download`，
   其中一个用 `curl --limit-rate 10k` 制造停读，另一个仍能快速完整下载；
   页面两侧峰值连接均不超过 1。
