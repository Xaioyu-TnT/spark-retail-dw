# 自然语言取数（Text2SQL）

用中文提问 → LLM 生成 DuckDB SQL → 执行 → 自报假设 + 5 条断言校验。

支持两个**表名/字段名完全一致**的数据源：

- **offline**：`warehouse_star` 的 6 张 parquet 表
- **realtime**：`demo_db` 的 ODS 订单/明细 + `rt_dw.dwd_order_detail`（Flink 实时落库）+ `rt_dw` 的 CDC 维表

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

| 表 | offline | realtime |
|---|---|---|
| `ods_orders` | parquet | MySQL `demo_db.ods_orders` |
| `ods_order_items` | parquet | MySQL `demo_db.ods_order_items` |
| `ods_users` / `ods_products` / `ods_region` | parquet | MySQL `demo_db.ods_*` → Flink CDC → `rt_dw.ods_*`（实时维表） |
| `dwd_order_detail` | parquet | `rt_dw.dwd_order_detail`（Flink 实时 sink）+ 实时维表 join |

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
| 接口测试 | 22 passed（正常 / 空结果 / 坏 SQL / 越权 / 双源对比 / 鉴权 / 限流等） |

测试报告：[report.html](report.html)　·　10 题真实 LLM 双边评测：[compare_result.txt](compare_result.txt)

## 用法

```bash
cd ai
pip install -r requirements.txt
source ~/.text2sql_env        # LLM_API_KEY / TEXT2SQL_API_KEY / RATE_LIMIT_PER_MINUTE

# 离线 / 实时 / 对比
python main.py "各品类的 GMV 是多少"
python main.py --source realtime "各品类的 GMV 是多少"
python main.py --source compare "各品类的 GMV 是多少"

# 10 道题的离线 / 实时双边评测
python run_eval.py
python compare.py
```

FastAPI（`TEXT2SQL_API_KEY` 必须已导出，否则 `/ask` 返回 503）：

```bash
export TEXT2SQL_API_KEY='换成你的 key'
uvicorn app:app --host 0.0.0.0 --port 8000
```

```bash
curl -s http://127.0.0.1:8000/health
curl -s -X POST http://127.0.0.1:8000/ask \
  -H "X-API-Key: $TEXT2SQL_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"question":"各品类的 GMV 是多少","source":"realtime"}'
```

`/ask` 需要 `X-API-Key` 请求头；服务端 key 来自 `TEXT2SQL_API_KEY`（未配置返回 503，缺失/错误返回 401）。
`/health` 保持公开。

接口测试（LLM 用 monkeypatch 固定 SQL，不依赖真实模型）：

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

鉴权与限流：

| 变量 / 行为 | 说明 |
|---|---|
| `TEXT2SQL_API_KEY` | 服务端 API Key；请求头 `X-API-Key` 必须一致。未配置时 `/ask` 返回 503；缺失或错误返回 401 |
| `RATE_LIMIT_PER_MINUTE` | 每个 API Key 每 60 秒的请求上限，默认 30；超限返回 429 并带 `Retry-After` |
| `/health` | 公开，不鉴权、不限流 |
| 限流实现 | 进程内 60 秒固定窗口，`threading.Lock` 保证并发不超发；多 worker / 多实例会各自计数 |

其它状态码：请求体缺字段或 `source` 非法 422；空问题 400；缺少 `LLM_API_KEY` 503；其它异常 500。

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
| `app.py` | FastAPI `/ask` / `/health` |
| `compare.py` | 10 题离线/实时同 SQL 评测 |
| `eval.py` / `run_eval.py` | 离线评测集与跑分 |
| `tests/` | pytest 接口自动化；`tests/data/cases.json` 为参数化用例 |
| `report.html` | 最近一次 pytest 报告 |
| `compare_result.txt` | 最近一次真实 LLM 10 题离线/实时双边评测输出 |

## 已知限制

- **只在 6 张表 + 已知口径内可靠**，超出范围会生成错误 SQL
- **不识别口径陷阱**：问「2 月到 3 月哪些品类增长」，它会答"全部增长"——但 3 月比 2 月多 3 天，这是日历效应，不是业务增长
- **实时维表由 CDC 同步**：`demo_db.ods_*` → Flink CDC → `rt_dw.ods_*`；但 `demo_db` 的维表初始数据仍由 `load_dims.py` 从离线 parquet 灌入，不是在线业务系统
- **实时源当前是快照回放**：按日 `GROUP BY` 是连续聚合；事件时间窗口另用排序回放 + watermark 验证（见 `stream/README.md`），实时数据是 2026-01-01~03-31 的快照
- **测试里的 LLM 被 mock**：保证确定性；真实模型评测用 `compare.py`，结果受模型波动影响
- **FastAPI 已有单 Key 鉴权与进程内限流**，但还没做审计日志 / 多 Key 轮换 / 分布式限流；`SELECT` 防护是静态规则 + DuckDB 查询阶段关闭外部访问，不是完整 SQL 解析器，生产仍要 TLS、只读账号与网络隔离
- **DuckDB 权限**：查询阶段外部访问关闭（offline 仅放行 `warehouse_star` 目录，realtime 只用已 ATTACH 的 MySQL），依赖 DuckDB 2.x 的 `allowed_directories` / `enable_external_access`
