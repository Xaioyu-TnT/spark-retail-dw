# 自然语言取数（Text2SQL）

用中文提问 → LLM 生成 DuckDB SQL → 执行 → 自报假设 + 5 条断言校验。

支持两个**表名/字段名完全一致**的数据源：

- **offline**：`warehouse_v2` 的 6 张 parquet 表（ODS 事实表按日分区；DWD 含维表字段与 `age_group`）
- **realtime**：`demo_db` 的 ODS 订单/明细 + `rt_dw.dwd_order_detail`（Flink 实时落库，DWD 直接消费 Kafka 维表流补齐维表字段）+ `rt_dw` 的 CDC 维表

因此同一条 SQL 可以直接在两边执行；`compare` 模式只让 LLM 生成一次 SQL，然后分别跑离线/实时并比对结果。

## 为什么不是「接个 API 就完事」

LLM 最容易犯的错不是语法错，是**给一个看起来正常的错答案**——不报错、不空结果，数字还像模像样。

所以这层做了三件事：

1. **自报假设**：「卖得最好」按销售额还是销量，必须在执行前写出来
2. **断言校验**：把数仓里的 5 条断言搬到取数结果上
3. **SQL 防护**：只允许单条 `SELECT` / `WITH ... SELECT`；DDL/DML、多语句、`read_*` / `*_scan` / `parquet_*` / `query` 等外部读取和动态 SQL 函数都会被拒绝；双引号伪装函数名也拦截

## 断言映射

| 数仓断言 | 取数层版本 | 抓什么 |
|---|---|---|
| 完整性 | 结果不能为空 | 时间过滤编错 → 静默返回空 |
| 唯一性 | 分组键不重复 | GROUP BY 漏列 |
| 有效性 | 金额非负、量级 ≤ 全盘 GMV | 口径算错，数字大十倍 |
| 时效性 | SQL 里的日期落在 2026-01-01 ~ 03-31 | 编造日期 |
| 一致性 | 分组之和 = 全量 GMV 9.313 亿 | 漏 join 导致少算 |

## 两个数据源

| 表 | offline（`warehouse_v2`） | realtime |
|---|---|---|
| `ods_orders` | parquet（按日分区） | MySQL `demo_db.ods_orders` |
| `ods_order_items` | parquet（按日分区） | MySQL `demo_db.ods_order_items` |
| `ods_users` / `ods_products` / `ods_region` | parquet | MySQL `demo_db.ods_*` → Flink CDC → `rt_dw.ods_*`（实时维表） |
| `dwd_order_detail` | parquet（12 列，含维表字段 `category` / `region_name` / `age_group`） | `rt_dw.dwd_order_detail`（Flink 实时 sink，DWD 流式维表 regular join 补齐字段；AI 层不再重复 join） |

离线侧用显式列投影固定对外 schema：`warehouse_v2` 的 `ods_order_items` 多出 `order_date`、DWD 多出 `event_time`，视图里都隐去，与实时 DWD 对齐为统一 12 列：`order_id, item_id, user_id, product_id, category, region_name, order_status, quantity, unit_price, amount, age_group, order_date`。

实时 DWD 的落地见 [../stream/README.md](../stream/README.md) 和 `stream/rt_mysql_ddl.sql`；
实时维表 CDC 见 `stream/rt_dims_ddl.sql`、`stream/load_dims.py`、`stream/dim_cdc.sql`；
实时连接使用 MySQL 用户 `cdc`（默认密码 `123456`，可用 `MYSQL_HOST` / `MYSQL_PORT` /
`MYSQL_USER` / `MYSQL_PASSWORD` 覆盖）。DuckDB 的 mysql 扩展需要先装一次：

```bash
python -c "import duckdb; duckdb.connect().execute('INSTALL mysql')"
```

## 数据源选择

`source` 参数支持 `auto` / `offline` / `realtime` / `compare`：

- `auto`：问题含「实时」→ realtime；含「离线」→ offline；同时含两者，或含「对账 / 流批 / 两边 / 比对」→ compare；否则 offline
- `compare`：LLM 生成一次 SQL → 在 offline / realtime 各跑一次 → 逐行比对（金额允许 1e-6 浮点容差，忽略行顺序）
- 显式传 `source` 优先于 auto

## 实测

| 项 | 结果 |
|---|---|
| 离线评测（10 题明确指标） | 10/10 通过 |
| 同一 SQL 离线 / 实时双跑 | 10/10 双方都过期望值，且两边一致 |
| 构造的 3 个错误 SQL | 全部拦截（漏 join / 放大十倍 / 编错年份） |
| 5 个正常查询 | 零误报 |
| 单次查询耗时 | 离线 7–42 ms；实时（MySQL 视图）约 130 ms |
| prompt 长度 | 全量 1382 字符 → 路由后 559–862 字符 |
| 接口测试 | 52 passed（正常 / 空结果 / 坏 SQL / 越权 / 双源对比 / 鉴权 / 多 Key / 限流 / 审计等，详见 report.html） |
| 本地 HTTPS（自签） | `run_https.sh` 实测：`curl -k /health` 200；无 Key `/ask` 401、带 Key 非法请求体 422；审计同步落盘 |

测试报告：[report.html](report.html)　·　10 题真实 LLM 双边评测：[compare_result.txt](compare_result.txt)

## 用法

```bash
cd ai
pip install -r requirements.txt
source ~/.text2sql_env        # LLM_API_KEY / TEXT2SQL_API_KEY(S) / RATE_LIMIT_PER_MINUTE / AUDIT_LOG_PATH

# 离线 / 实时 / 对比
python main.py "各品类的 GMV 是多少"
python main.py --source realtime "各品类的 GMV 是多少"
python main.py --source compare "各品类的 GMV 是多少"

# 10 道题的离线 / 实时双边评测
python run_eval.py
python compare.py
```

FastAPI（至少配置一个 Key，否则 `/ask` 返回 503）：

```bash
# 推荐：多 Key；冒号后是 label（写进审计，不要填明文 key）
export TEXT2SQL_API_KEYS='bi-key-xxx:bi,ops-key-yyy:ops'
# 也支持 JSON（对象 key→label，或数组 [{"key":...,"label":...}]）
# export TEXT2SQL_API_KEYS='{"bi-key-xxx":"bi","ops-key-yyy":"ops"}'
# 旧单 Key 继续兼容，label 固定为 default；可与多 Key 同时生效
export TEXT2SQL_API_KEY='legacy-key-zzz'

uvicorn app:app --host 0.0.0.0 --port 8000
```

```bash
curl -s http://127.0.0.1:8000/health
curl -s -X POST http://127.0.0.1:8000/ask \
  -H "X-API-Key: bi-key-xxx" \
  -H 'Content-Type: application/json' \
  -d '{"question":"各品类的 GMV 是多少","source":"realtime"}'
```

`/ask` 需要 `X-API-Key` 请求头；两个 Key 变量都未配置返回 503，缺失/错误返回 401，超限返回 429 + `Retry-After`。
`/health` 保持公开，不鉴权、不限流、不写审计。审计默认写到 `logs/ask_audit.jsonl`，每次 `/ask` 响应带 `X-Request-ID` 便于对照。

可选本地 HTTPS（自签证书仅用于本地/内网验证，默认不开启）：

```bash
bash run_https.sh            # 缺证书会先调用 gen_selfsigned_cert.sh；默认 127.0.0.1:8443
curl -k https://127.0.0.1:8443/health
curl -k -X POST https://127.0.0.1:8443/ask \
  -H "X-API-Key: $TEXT2SQL_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"question":"各品类的 GMV 是多少","source":"offline"}'

# 等价手动方式
bash gen_selfsigned_cert.sh
uvicorn app:app --host 127.0.0.1 --port 8443 \
  --ssl-keyfile certs/localhost.key --ssl-certfile certs/localhost.crt
```

`run_https.sh` 支持 `HTTPS_HOST` / `HTTPS_PORT` / `PYTHON_BIN` 覆盖（远程访问时设 `HTTPS_HOST=0.0.0.0`；未激活 venv 时用 `PYTHON_BIN=/path/to/venv/bin/python bash run_https.sh`）；证书默认在 `certs/localhost.{crt,key}`（已 gitignore）。脚本需要 bash 与 OpenSSL 1.1.1+（`-addext` 生成 SAN，已在 VM 的 OpenSSL 3.0 实测）。
生产不要用自签证书：应使用正式证书并放在反向代理/网关后面，同时保持 `TEXT2SQL_API_KEY(S)` 只通过环境变量注入。

接口测试（LLM 用 monkeypatch 固定 SQL，不依赖真实模型；审计日志写到 pytest 临时目录，不污染仓库）：

```bash
pytest --html=report.html --self-contained-html
```

## 接口说明

`POST /ask`：

```json
{"question": "各品类的 GMV 是多少", "source": "auto"}
```

单源响应主要字段：

| 字段 | 含义 |
|---|---|
| `source` | 解析后实际用的数据源（offline/realtime） |
| `routed_tables` | 路由选中的表 |
| `assumption` / `sql` | 模型自报的歧义假设与生成的 SQL |
| `ok` | 查询是否执行成功 |
| `columns` / `rows` | 查询结果（含时间与浮点原始值） |
| `error` | 执行/安全检查错误；成功时为 null |
| `validation` / `validation_ok` | 5 条断言的问题列表 / 是否全过 |

`source=compare` 返回 `offline`、`realtime` 两个子结果和一个 `consistent` 字段。

### 鉴权、限流与审计

| 变量 / 行为 | 说明 |
|---|---|
| `TEXT2SQL_API_KEYS` | 多 Key：`key1:label1,key2:label2`，或 JSON `{"key1":"label1"}` / `[{"key":"key1","label":"label1"}]`。label 可省略（自动 `key-1`、`key-2`…；建议唯一，便于审计区分）；每个 Key 独立限流；格式非法时整体 fail closed，`/ask` 返回 503 |
| `TEXT2SQL_API_KEY` | 兼容旧单 Key，label 固定 `default`；可与 `TEXT2SQL_API_KEYS` 同时生效。同一 Key 同时出现时 label 以多 Key 配置为准 |
| `X-API-Key` | 请求头；两个 Key 变量都未配置返回 503；缺失/错误返回 401（用 `secrets.compare_digest` 恒定时间比较） |
| `RATE_LIMIT_PER_MINUTE` | 每个 API Key 每 60 秒的请求上限，默认 30；非法/≤0 回退 30；超限返回 429 并带 `Retry-After`（1–60 秒） |
| `AUDIT_LOG_PATH` | `/ask` 审计 JSONL 路径，默认 `ai/logs/ask_audit.jsonl`；相对路径按启动时 cwd 解析 |
| `X-Request-ID` | `/ask` 响应头（32 位 hex），与审计里的 `request_id` 一一对应 |
| `/health` | 公开，不鉴权、不限流、不写审计 |
| 限流实现 | 进程内 60 秒固定窗口，`threading.Lock` 保证并发不超发；多 worker / 多实例会各自计数 |
| 鉴权失败与额度 | 先鉴权后限流：401/503 不消耗额度；通过鉴权后的请求（含 400/422）计入额度，额度耗尽时 429 优先于 422 |

审计 JSONL（每次 `POST /ask` 写一行，`/health` 不写）：

| 字段 | 说明 |
|---|---|
| `request_id` | 请求 ID，与响应头 `X-Request-ID` 一致 |
| `ts` | 请求开始时间（UTC，ISO-8601 毫秒精度） |
| `key_label` | 命中的 label（`default` / 配置的 label），或 `anonymous`（没带 Key）、`unknown`（Key 错误）、`unconfigured`（未配置）、`config-error`（配置非法）；**不写明文 Key** |
| `question` / `source` | 请求里的问题与 source（缺省记为 `auto`；解析失败为 `null`；`question` 超过 1000 字符截断） |
| `resolved_source` | 实际使用的数据源（`offline` / `realtime` / `compare`；仅成功响应有值） |
| `status_code` / `elapsed_ms` | HTTP 状态码 / 总耗时（毫秒） |
| `ok` | 单源取响应 `ok`；`compare` 要求两边都成功且 `consistent=true`；非 2xx 一律 `false` |
| `error` | 错误摘要（最长 300 字符；比较/失败原因会带 `offline:` / `realtime:` 前缀） |
| `validation` / `validation_ok` | 断言校验问题摘要（最多 10 条，每条 200 字符）/ 是否全过；非 200 或响应无该字段为 `null` |

- 审计不记录请求头与明文 Key；已知 Key、`sk-*`、`Bearer`、`password=`/`api_key=` 等敏感串在 `question` / `error` / `validation` 中会被替换为 `***`。
- 写审计失败（如目录不可写）只向 stderr 报错、不影响 `/ask` 响应（fail-open）；`logs/` 与 `certs/` 已 gitignore。
- 例（成功请求）：

  ```json
  {"request_id":"f62430fd124f435cb8b0d09d5e7cc558","ts":"2026-12-18T12:41:39.687+00:00","key_label":"bi","question":"各品类的 GMV 是多少","source":"auto","resolved_source":"offline","status_code":200,"elapsed_ms":12.34,"ok":true,"error":null,"validation":[],"validation_ok":true}
  ```

其它状态码：请求体缺字段或 `source` 非法 422；空问题 400；缺少 `LLM_API_KEY` 503；Key 配置非法 503；其它异常 500。

## 结构

| 文件 | 作用 |
|---|---|
| `db.py` | offline / realtime 两套 DuckDB 视图（表名完全一致） |
| `schema_desc.py` | 生成 schema.txt，给模型看的口径与表说明 |
| `router.py` | 按问题裁剪表；`detect_source` 识别数据源 |
| `llm.py` | 调模型，要求返回 `{assumption, sql}` |
| `runner.py` | 执行防护：语法错 / 空结果 / 海量行 / 非 SELECT / 外部文件 |
| `check.py` | 5 条断言校验 |
| `service.py` | 单源 / 双源对比的统一服务逻辑 |
| `main.py` | 命令行入口（支持 `--source`） |
| `app.py` | FastAPI `/ask` / `/health`、鉴权与限流依赖 |
| `api_keys.py` | 多 Key 解析（逗号 / JSON）与旧单 Key 兼容；`secrets.compare_digest`；不写日志 |
| `audit.py` | 审计 JSONL + ASGI 中间件（请求/响应摘要、脱敏、`X-Request-ID`） |
| `gen_selfsigned_cert.sh` | 生成本地自签 HTTPS 证书（`certs/`，已 gitignore） |
| `run_https.sh` | 可选本地 HTTPS 启动脚本（缺证书自动生成） |
| `compare.py` | 10 题离线/实时同 SQL 评测 |
| `eval.py` / `run_eval.py` | 离线评测集与跑分 |
| `tests/` | pytest 接口自动化；`tests/data/cases.json` 为参数化用例；`test_auth.py` 鉴权/限流、`test_multi_key.py` 多 Key、`test_audit.py` 审计 |
| `report.html` | 最近一次 pytest 报告 |
| `compare_result.txt` | 最近一次真实 LLM 10 题离线/实时双边评测输出 |
| `logs/` | 运行期审计日志默认目录（已 gitignore） |

## 已知限制

- **只在 6 张表 + 已知口径内可靠**，超出范围会生成错误 SQL
- **不识别口径陷阱**：问「2 月到 3 月哪些品类增长」，它会答"全部增长"——但 3 月比 2 月多 3 天，这是日历效应，不是业务增长
- **实时维表由 CDC 同步**：`demo_db.ods_*` → Flink CDC → `rt_dw.ods_*` + Kafka `dim_*_cdc`；DWD 直接消费 Kafka 维表流（regular join，非 temporal；维表变更会重发对应 DWD 行）；`demo_db` 的维表初始数据仍由 `load_dims.py` 从离线 parquet 灌入，不是在线业务系统；该路径需要 TaskManager 4GB（默认 1728m 会 OOM）
- **实时源当前是快照**（2026-01-01~03-31）：主 DWS 按日连续聚合；事件时间窗口直接读 DWD 的 `event_time`（由 `backfill_event_time.py` 在 `order_date` 上补齐确定性日内时间），历史快照乱序用 95 天 watermark bootstrap + 0 元哨兵收卷；这不是线上埋点，生产需真实业务事件时间与分钟级 watermark（见 `stream/README.md`）
- **测试里的 LLM 被 mock**：保证确定性；真实模型评测用 `compare.py`，结果受模型波动影响
- **FastAPI 的鉴权/限流/审计是单进程本地实现**：多 Key 来自环境变量（无在线轮换/吊销接口）；限流按进程计数（多 worker 各自计数，重启清零）；审计为本地 JSONL 追加（多 worker/多实例下可能交错，生产应接集中日志采集）；`question` 原文会写入审计，需按数据合规要求控制访问与保留期；默认 HTTP，`run_https.sh` 自签证书仅适合本地/内网验证，生产需正式证书 + 反向代理；`SELECT` 防护是静态规则 + DuckDB 查询阶段关闭外部访问，不是完整 SQL 解析器，生产仍要只读账号与网络隔离
- **DuckDB 权限**：查询阶段外部访问关闭（offline 仅放行 `warehouse_v2` 目录，realtime 只用已 ATTACH 的 MySQL），依赖 DuckDB 2.x 的 `allowed_directories` / `enable_external_access`
