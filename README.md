# 电商与零售数仓（Spark 离线 + Flink 实时 + Text2SQL）

基于 Apache Spark 3.5 的离线数据仓库实践：按 **ODS → DWD → DWS → ADS** 四层建模，
覆盖分区设计、增量处理、数据倾斜调优、任务调度与可视化。

另补了一条 **MySQL CDC → Kafka → Flink** 的实时链路，用 90 天流批对账验证：
实时 GMV = 离线 GMV = **931,323,579.76**。

再往上是自然语言取数层：LLM 生成 DuckDB SQL、自报假设、过 5 条断言；离线与实时两套
同名表让同一句问题可以双边执行对比；FastAPI 暴露 `/ask`（多 Key + 按 Key 限流 + 审计日志 +
可选 HTTPS），pytest 覆盖 52 个用例。

![数据看板](docs/dashboard.png)

## 1. 做了什么

| 能力 | 实现 | 可验证的结果 |
|---|---|---|
| 四层数仓 | 5 张源表 → 120,322 行明细宽表 → 3 张汇总表 → 3 张主链路 ADS（辅助零售分支另产 RFM） | 90 个日期分区 |
| 增量处理 | `partitionOverwriteMode=dynamic`，目标日期校验，维度 SHA-256 快照复用/刷新 | 单日 **7.4 秒** vs 全量 18.5 秒（本次 12/21 实测） |
| 数据倾斜 | 构造 90% 热点 → 定位 → 加盐两阶段聚合 | 最大分区占比 **91.2% → 37.0%**；两阶段结果与直接聚合核对；占比不是耗时降幅 |
| 同分布合成零售数据 | UCI Online Retail schema 的 54.8 万行合成交易，含取消单/负数量/空客户号 | 清洗后 52.96 万行，产出 RFM（独立分支，不是真实 UCI 数据） |
| 调度 | DolphinScheduler 增量 ETL → 质量校验（脚本已入库；`run_daily.sh` 可兜底） | 历史实例 SUCCESS，24 秒；12/21 脚本直测 rc=0；失败退出码非 0 阻断下游 |
| 可视化 | ADS 同步 MySQL → matplotlib 六宫格 | 6 张图，PNG 直出 |
| 实时链路 | MySQL CDC → Kafka → Flink 分层（DWD 明细 / DWS 按日 / ADS）；DWD/ADS 落 MySQL | 90 天 GMV **931,323,579.76**，与离线一致 |
| 实时维表 CDC | `demo_db` 用户/商品/地区 → Flink CDC → `rt_dw` 维表 | 20,000 / 200 / 6 行；增删改验证通过 |
| DWD 维表关联 | DWD 直接消费 Kafka 维表流 `dim_*_cdc`（regular stream join；非 temporal）补齐 category / region_name / age_group | 120,322 行维表字段全非空；AI 层不再 join |
| 事件时间窗口 | 源表补齐 `event_time`（日内时间）→ DWD → watermark + 1 天 TUMBLE | 90 天；931,323,579.76；与 DWS 逐日差异 0 |
| 实时 BI | 实时 vs 离线日 GMV 对账看板 | 90 天；最大日差 2.79e-08 元；0 天超阈值 |
| 交互式 BI | Streamlit + Plotly 读离线 `dw_ads` 与实时 `rt_dw`；趋势/差值/品类/年龄/日期筛选/健康校验/降级 | 5/5 对账 PASS；[截图](docs/interactive_bi.png)、[验证记录](docs/interactive_bi.md)、[说明](stream/BI_README.md) |
| 自然语言取数 | LLM 生成 DuckDB SQL + 5 条断言 + SELECT-only 防护；离线/实时/对比 | 10/10；3 个坏 SQL 全拦；双边 10/10 |
| 服务与测试 | FastAPI `/ask`（多 Key + 限流 + 审计日志 + 可选 HTTPS）+ pytest 接口自动化 | 52 passed；报告 [`ai/report.html`](ai/report.html) |

## 2. 架构

```
数据源 CSV ──► ODS（原样入湖；事实表按 order_date 分 90 个日分区，维表不分区）
                 │ 5 表 join（事实 + 维度）
                 ▼
             DWD（明细宽表：按 order_date 分 90 个日分区）
                 │ 按维度聚合
                 ▼
             DWS（品类×日 / 用户×日 / 年龄段×日）
                 │ 业务口径
                 ▼
             ADS（GMV·UV / 品类占比 / 年龄分布；RFM 属辅助零售分支）
                 │ 同步 MySQL
                 ▼
             可视化看板
```

实时链路：

```
MySQL 8.0（demo_db：ods_orders 100,000 含 event_time / ods_order_items 200,008）
      │ Flink CDC 3.4.0（读 binlog）
      ▼
Kafka ODS（ods_orders_cdc / ods_order_items_cdc）
      │ DWD：双流 join、过滤 paid、消费 Kafka 维表流（regular join）、带 event_time
      │      → dwd_order_detail（120,322 行；含 category/region_name/age_group/event_time）
      ▼
Kafka DWD（dwd_order_detail，upsert-kafka）
      ├──► DWS：按 order_date 汇总 → dws_daily_gmv（90 个 dt）
      ├──► 事件时间窗口：event_time + 95 天 watermark + 1 天 TUMBLE → 90 天
      ├──► ADS：print 日 GMV + MySQL rt_dw.ads_daily_gmv
      └──► 流批对账：离线 DWD 重算 GMV = 931,323,579.76（一致）
```

血缘图见 `docs/lineage.png`，完整项目复盘见 `docs/项目复盘.docx`；
完整图文讲解见 [`项目完整解释（12/18 更新版）`](docs/项目完整解释-离线数仓+实时数仓+Text2SQL-1218.docx)
（PDF：[同文件](docs/项目完整解释-离线数仓+实时数仓+Text2SQL-1218.pdf)）。
实时链路的启动命令、11 个坑和验证结果见 [`stream/README.md`](stream/README.md)；VM 重启后的冷启动/重启可直接跑 `bash scripts/start_realtime.sh`（幂等，保留已有 topic/数据）。

AI 取数层：

```
offline parquet（warehouse_v2） ─┐
                                ├─ DuckDB 同名 6 表（统一 12 列）→ LLM 生成 SQL → 5 条断言 → CLI / FastAPI(/ask)
realtime MySQL（rt_dw） ────────┘
```

`--source offline|realtime|compare` 选择数据源；详见 [`ai/README.md`](ai/README.md)。

## 3. 快速开始

```bash
# 1. 依赖
pip install pyspark==3.5.3 pandas matplotlib pymysql sqlalchemy
# 需要 JDK 17：export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# 2. 起 MySQL（BI 需要）；MinIO 当前只是实验性服务，默认不启动
#    可先 cp .env.example .env 并改密码；生产不要用默认 123456
docker compose up -d
#    仅当要实验 MinIO 时：docker compose --profile object-storage up -d

# 3. 生成模拟业务数据（10 万订单 / 20 万明细）
python jobs/gen_data.py

# 4. 全量构建四层数仓（约 19 秒）
python jobs/etl_full_v2.py

# 5. 按日增量（只处理指定日期）
python jobs/etl_incr.py 2026-01-15

# 6. 数据倾斜实验
python jobs/skew_demo.py

# 7. UCI schema 同分布合成零售数据（54.8 万行）+ RFM（独立辅助分支）
python jobs/gen_realistic.py
python jobs/etl_real.py

# 8. 同步到 MySQL 并出看板
python jobs/prep_bi.py
python jobs/dashboard.py

# 9. 实时链路（MySQL CDC → Kafka → Flink 分层 DWD/DWS/ADS，步骤见 stream/README.md）
#    分层作业：stream/cdc_*.sql → stream/dwd_order_detail.sql → stream/dws_ads_daily_gmv.sql

# 10. Text2SQL：见 ai/README.md（--source offline/realtime/compare、FastAPI、pytest）
```

## 4. 目录

```
.
├─ jobs/
│  ├─ gen_data.py        生成 5 张业务表
│  ├─ etl_full_v2.py     v2 全量构建
│  ├─ etl_incr.py        按日增量 + 目标日期校验 + 维度快照
│  ├─ skew_demo.py       倾斜实验（分区行数 + 两阶段聚合 + 写盘耗时）
│  ├─ gen_realistic.py   生成同分布合成零售数据（不是 UCI 原始文件）
│  ├─ etl_real.py        零售分支 ETL + RFM
│  ├─ quality_checks.py  检查质量门与故障注入共用的 5 条断言函数
│  ├─ dim_utils.py       维度 CSV SHA-256 快照/刷新
│  ├─ chk_v2.py          结果校验（含 DWD/ADS GMV 总额）
│  ├─ prep_bi.py         ADS → MySQL
│  └─ dashboard.py       看板出图
├─ scripts/
│  ├─ run_daily.sh       cron/手动兜底：增量 ETL + 质量校验，失败退出
│  ├─ wf_run_incr.sh     DolphinScheduler run_incr 节点入口
│  ├─ run_quality.sh     DolphinScheduler check_quality 节点入口
│  ├─ backup_mysql.sh    本地 MySQL 逻辑备份（演示级）
│  └─ realtime_quality_gate.py  实时链路自动质量门（34 项）
├─ stream/               实时链路：MySQL CDC → Kafka → Flink（见 stream/README.md）
├─ ai/                   自然语言取数层（Text2SQL，见 ai/README.md）
├─ docs/                 看板图、血缘图、项目复盘、数据质量与调度说明
└─ docker-compose.yml    MySQL 8.0（MinIO 为可选 profile）
```

## 5. 关键设计说明

**为什么分四层**：ODS 只做留存不改数据；DWD 统一清洗与打平，只保留支付成功订单；
DWS 预聚合避免重复扫描明细；ADS 面向业务口径，出问题能逐层回溯。

**金额为什么用 decimal**：Spark 的 `double` 在展示时输出 `1.028E7` 科学计数法，且浮点累加有精度误差。
本项目 DWD 的 `amount` 计算后存 `DECIMAL(12,2)`，DWS / ADS 的汇总金额存 `DECIMAL(22,2)`；
ODS 的 `unit_price` 保持 `DOUBLE`。

**增量怎么保证不重复写**：开启动态分区覆盖后，`write.mode("overwrite")` 只替换
本次写到的分区；验证方式是比对分区目录时间戳与总行数（90 个分区不变、12 万行不变）。
增量脚本会先校验目标日期真实存在于源 `orders.csv`；三个维度表通过 `_dim_manifest.json` 的
SHA-256 判断是否变化，没变就复用 ODS 快照，变了/缺失/显式 `--refresh-dims` 才重载。
事实 CSV 仍需全文件扫描（CSV 不能像 Parquet 那样按日期目录裁剪）；动态覆盖只保护本次写入的分区，
不会自动修复未写入分区——这由质量门检查预期日期和分区目录来兜底。

**倾斜为什么不靠调参解决**：倾斜是数据分布问题，加盐把热点 key 拆成多个子 key
并行处理后合并，比调 `shuffle.partitions` 更根本。

## 6. 数据质量与 Hive 外表

**数据质量**（`jobs/check_quality.py` + `jobs/quality_checks.py`）：五条断言覆盖完整性、唯一性、有效性、时效性、一致性，
任一失败即 `sys.exit(1)`，调度层可据此阻断下游。断言函数抽到 `quality_checks.py`，故障注入跑同一组函数。

```
[PASS] 完整性  ods_orders 100,000=源 100,000；ods_order_items 200,008=源 200,008；users 20,000=源 20,000；products 200=源 200；region 6=源 6
[PASS] 唯一性  总行数 120,322 vs 主键去重 120,322（重复 0）
[PASS] 有效性  空值 0 行；非 paid 0 行；数量<=0 0 行；单价<=0 0 行；金额<=0 0 行；金额算错 0 行
[PASS] 时效性  源日期 90 天，DWD 90 天；缺失 0 天，多出 0 天，缺分区目录 0 个，空分区 0 个
[PASS] 一致性  总行数 120,322 vs 基线 120,322（偏差 0.00%，阈值 1%）
```

预期日期来自源 `orders.csv`，不是从 DWD 自身反推；时效性同时检查 DWD 日期集合和物理分区目录。

**故障注入：验证断言本身有效**（`jobs/inject_faults.py`）

断言写完不等于有效——得造坏数据去撞它。脚本直接调用质量门的同一组 `quality_checks.py` 函数，注入 7 类故障：

| # | 故障类型 | 注入方式 | 对应断言 | 结果 |
|---|---|---|---|---|
| 1 | 重复主键 | 复制 10 行再 union 回来 | 唯一性 | FAIL（已拦截） |
| 2 | 负金额 | 把一个订单的金额改成 -1 | 有效性 | FAIL（已拦截） |
| 3 | 金额算错 | 把一个订单金额 +100，与 数量×单价 对不上 | 有效性 | FAIL（已拦截） |
| 4 | 空值 | 把一个订单的 category 置空 | 有效性 | FAIL（已拦截） |
| 5 | 缺分区 | 删掉 2026-02-15 一整天的数据 | 时效性 | FAIL（已拦截） |
| 6 | 基线偏差 | 多塞 1500 行（+1.25%，超 ±1% 容差） | 一致性 | FAIL（已拦截） |
| 7 | 丢行 | ODS 少 100 行，与源文件对不上 | 完整性 | FAIL（已拦截） |

结果：**7/7 全部被拦截**，同时正常链路 **5/5 PASS**（说明断言没有误报）。
完整报告见 [`docs/quality_report.md`](docs/quality_report.md)；
本次离线数仓加固的逐项修复与实测命令见
[`docs/offline_fix_report_2026-12-21.md`](docs/offline_fix_report_2026-12-21.md)。

**Hive 外表**（`hive/hive_ddl.py`）：用 Spark 内置 Hive 支持（Derby 元数据库）跑真实 DDL，把已有 parquet 目录注册成外部分区表：

```sql
CREATE EXTERNAL TABLE dwd_order_detail_ext (
  order_id INT, item_id INT, user_id INT, product_id INT,
  category STRING, region_name STRING, order_status STRING,
  quantity INT, unit_price DOUBLE, amount DECIMAL(12,2), age_group STRING
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '/home/data/bigdata/jobs/warehouse_v2/dwd_order_detail';

MSCK REPAIR TABLE dwd_order_detail_ext;   -- 自动登记 90 个分区
```

验证结果：建表后分区为空 → REPAIR 后 90 个分区；查询计划出现
`PartitionFilters: [(order_date = 2026-01-15)]` 说明分区裁剪生效；
`DROP TABLE` 前后数据目录文件数均为 362，印证「外部表只删元数据、不删数据」。

## 7. 调度（DolphinScheduler）

仓库补齐了调度入口（VM 上部署在 `/home/data/bigdata/jobs/`，源文件在 `scripts/`）：

- `scripts/wf_run_incr.sh`：DolphinScheduler 的 `run_incr` 节点，跑增量 ETL
- `scripts/run_quality.sh`：`check_quality` 节点，跑 5 条质量断言
- `scripts/run_daily.sh`：cron/手动兜底入口，现在会接着跑质量校验并把失败退出码传出去

依赖编排：

```
run_incr（SSH 回宿主机，跑 Spark 增量）
    │ 成功才继续
check_quality（SSH 回宿主机，5 条断言）
    │ 失败
下游阻断，实例标红
```

- 定时：`0 0 2 * * ? *`（每天 02:00，Asia/Shanghai）
- 历史实例：VM 上 DolphinScheduler 3.2.2 工作流实例 #2 **SUCCESS**，总耗时 24 秒，两个任务退出码均为 0（12/18 记录；12/21 未重启 DS 容器，直接用上面三个脚本在 VM 上验证）
- 12/21 直接验证：`wf_run_incr.sh` rc=0、`run_quality.sh` rc=0；`run_daily.sh` 正常日期 rc=0、非法目标日期 rc=1 且跳过质量校验
- 详细配置、踩坑与面试话术见 [docs/scheduling.md](docs/scheduling.md)

### 踩过的坑

| 现象 | 原因 | 解决 |
|---|---|---|
| 找不到 SSH 任务节点 | 该发行版节点列表没有 SSH | SHELL 节点 + 容器内 ssh 命令 |
| 任务 1 秒失败 exit 127 | 长命令被折行，第二行当命令执行 | 配 `~/.ssh/config` 别名，命令收成一行 |
| 节点面板置灰 | 工作流上线后背锁定 | 下线 → 编辑 → 保存 → 重新上线 |

## 8. 实时链路（MySQL CDC → Kafka → Flink 分层）

在离线数仓之外补的实时链路：MySQL 8.0 的 `ods_orders` / `ods_order_items` 经 Flink CDC
读 binlog 写入 Kafka ODS；Flink SQL 再做 DWD（明细 + 消费 Kafka 维表流 + event_time）→
DWS（按日）→ ADS。DWD 与 ADS 同时经 JDBC sink 落到 MySQL `rt_dw`。

| 层 | 结果 |
|---|---|
| ODS | `ods_orders_cdc` 100,000 / `ods_order_items_cdc` 200,008 |
| DWD | Kafka + MySQL 各 120,322 行；`SUM(amount)` = 931,323,579.76；含 event_time 与维表字段 |
| DWD 维表字段 | category / region_name / age_group 全部非空（DWD 直接消费 Kafka 维表流 `dim_*_cdc`；regular join，非 temporal） |
| DWS | Kafka 90 个 `dt`，逐日 GMV 合计 931,323,579.76（过滤 0 元哨兵） |
| ADS | print + MySQL `rt_dw.ads_daily_gmv` 90 行；与 DWD 逐日差异 0 |
| 事件时间窗口 | 读 DWD 的 `event_time`，95 天 watermark bootstrap + 1 天 TUMBLE：90 个日窗口，合计 931,323,579.76 |
| 维表 CDC | `demo_db.ods_users/products/region` → Flink CDC → `rt_dw`：20,000 / 200 / 6 行 |
| BI 对账 | 实时 vs 离线日 GMV 看板：90 天，最大日差 2.79e-08 元，0 天超阈值 |
| 交互式 BI | Streamlit 看板读 `dw_ads` / `rt_dw`：90 天趋势、日差、品类/年龄、日期筛选、5 项健康校验与自动降级；只读、非实时生产 |
| 自动质量门 | `scripts/realtime_quality_gate.py`：源库/DWD/ADS/事件窗口/维表 + 源表/DWD event_time、DWD 维表字段共 34 项 | 34/34 PASS，退出码 0 |
| 对账 | DWS / ADS / MySQL 源库逐日对比，最大浮点差 2.8e-08 |
| 踩坑 | 11 条（MySQL 8.4 / 认证 / UTC / slot / checkpoint / 重复快照 / upsert-kafka / watermark / utf8mb4 等） |

启动步骤、文件说明、验证结果见 [`stream/README.md`](stream/README.md)；VM 重启后先跑 `bash scripts/start_realtime.sh` 补起 Flink/BI/缺失作业（保留已有数据，不删 topic/表）；分层 SQL、维表 CDC、
事件时间窗口与实时 BI 脚本在 `stream/` 目录下，源库 DDL、实时 MySQL DDL 与复核 SQL 也放在那里。
交互式 BI（Streamlit + Plotly）在 `stream/interactive_bi.py`，读离线 `dw_ads` 与实时 `rt_dw`，
提供 90 天趋势、日差、品类/年龄、日期筛选、健康校验与自动降级；说明见
[`stream/BI_README.md`](stream/BI_README.md)，截图见 [`docs/interactive_bi.png`](docs/interactive_bi.png)，
验证记录见 [`docs/interactive_bi.md`](docs/interactive_bi.md)。

<p align="center"><img src="docs/interactive_bi.png" alt="交互式 BI 看板：90 天趋势、日差、品类/年龄、5 项健康校验" width="820"></p>

## 9. 自然语言取数与服务

`ai/` 下是 Text2SQL 取数层：中文问题 → 路由选表 → LLM 生成 DuckDB SQL + 自报假设 → 5 条断言校验。
离线源用 `warehouse_v2`，实时源用 MySQL `rt_dw`；两边通过显式列投影统一为 12 列（DWD 隐去 event_time），
因此同一条 SQL 可在两边执行：

- `--source offline|realtime|compare`：对比模式只生成一次 SQL，两边各跑一次并逐行比对
- SQL 防护：只允许单条 SELECT / WITH，DDL/DML、多语句、`read_*` / `*_scan` / `parquet_*` / `query` 等外部读取与动态 SQL 会被拒绝；DuckDB 查询阶段关闭外部文件访问（离线仅放行项目数据目录，实时只用 MySQL）
- FastAPI：`GET /health`、`POST /ask`（请求体 `{question, source}`）；`/ask` 支持多 Key
  （`TEXT2SQL_API_KEYS`，兼容旧 `TEXT2SQL_API_KEY`）、按 Key 60 秒窗口限流（默认 30 次，
  429 + `Retry-After`）、每次请求写审计 JSONL 并返回 `X-Request-ID`；`run_https.sh` 可本地 HTTPS
- 测试：**52 个 pytest 用例**覆盖正常/空结果/坏 SQL/越权/双源对比/鉴权/限流/多 Key/审计等；报告在 `ai/report.html`
- 实测：离线 10/10；同一 SQL 离线/实时双边 10/10；接口测试 52 passed

完整说明、接口字段与限制见 [`ai/README.md`](ai/README.md)。

## 10. 已知限制

- 模拟业务数据为均匀随机分布，品类占比接近 18%；辅助零售分支（`etl_real.py`）用的是
  UCI schema 同分布合成数据，才体现长尾，不能当作真实 UCI 数据或真实市场结论。
- 离线增量仍需全量扫描事实 CSV；维度表用 `_dim_manifest.json` 做 SHA-256 快照复用/刷新；
  `partitionOverwriteMode=dynamic` 只保护本次写入的日期分区，未写入的分区由质量门检查兜底。
- RFM 是辅助零售分支的简化版：当前代码按 R≤30 天、M>3000 元固定阈值分 4 群，F 计算了但
  未参与分群；数据字典已按实际代码口径改写，不能把它讲成完整的三维分位数打分模型。
- MinIO 是可选 profile，当前离线主链路/BI 不调用它；`docker compose up -d` 默认只启动 MySQL。
  MySQL 默认密码仍是演示值 `123456`（可用 `.env` 覆盖）；初始化后再改环境变量不会自动改已有库密码。
  备份脚本 `scripts/backup_mysql.sh` 只是演示级逻辑备份，没有生产备份、恢复演练和监控。
  配置、验证和剩余边界见 [`docs/infrastructure.md`](docs/infrastructure.md)。
- 运行在 local 模式，未验证 YARN/K8s 提交；VM 上曾用 DolphinScheduler 编排「增量 ETL → 质量校验」
  （脚本已入仓；12/21 未重启 DS 容器，直接跑了两个入口脚本），但还没有做生产级高可用、告警和重试演练。
- 实时 BI 已有静态对账 PNG + Streamlit 交互式看板（只读、90 天历史快照、非实时生产）；看板无登录/权限、
  无生产部署与告警，默认沿用演示级 MySQL 账号，生产需反代 + 只读账号/SSO 或迁移 BI 工具。
- 实时链路 DWD / DWS 已落 Kafka，DWD / ADS / 维表 / 窗口结果已落 MySQL；ADS 保留 print。
  主 DWS 仍是按日连续聚合；事件时间窗口读源表补充的 `event_time`，历史快照乱序用 95 天
  watermark bootstrap + 0 元哨兵收卷，**不是接入了真实线上埋点**；生产要换成真实业务事件时间、
  分钟级 watermark 与迟到/乱序处理。DWD 直接消费 `dim_cdc.sql` 双写到 Kafka 的维表流
  `dim_users_cdc / dim_products_cdc / dim_region_cdc`，用 **regular stream join** 补齐维表字段；
  严格说不是 temporal join：维表变更会让 DWD 重新输出对应行（upsert 覆盖），也不是历史版本对齐。
  该路径需要把 VM 的 TaskManager 内存从默认 1728m 提到 **4096m**（1728m 时实测 OOM）；维表源由
  `load_dims.py` 从离线 parquet 初始化。
- Text2SQL 测试里的 LLM 被 mock 以保证确定性；FastAPI 已支持多 Key（环境变量配置）、
  按 Key 进程内限流、JSONL 审计和可选自签 HTTPS，但仍没有在线轮换/吊销、集中限流、审计轮转、
  TLS 正式证书和分布式限流。SQL 防护是静态规则 + DuckDB 查询阶段关闭外部访问，不是完整
  SQL 解析器；生产仍要只读账号与网络隔离。
- 零售数据集为「UCI Online Retail schema 的同分布合成数据」：公开数据集下载受限（约 10 KB/s
  且不支持断点续传，30 分钟未取到完整包），故用幂律分布 + 季节波动模拟，ETL 可直接切真实文件。
