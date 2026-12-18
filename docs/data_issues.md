# 已知问题与修复记录

> 记录项目中发现的数据 / 文档问题，以及处理到哪一步。
> 刻意区分「已修复」与「根因未修」——补数据不等于修流程。

## 2026-12-18 · 当前状态复核

以下为最近一次复核结果，旧的 12-06 记录保留在下面作为过程：

| 项 | 2026-12-18 复核结果 |
|---|---|
| ODS 分区 | `warehouse_v2/ods_orders`、`ods_order_items` 均为 90 个 `order_date` 分区、无顶层 part 文件；`etl_full_v2.py` / `etl_incr.py` 都按 `order_date` 分区写入；README / data_dictionary 已同步 |
| DWS 年龄段 | `dws_age_day` 90 个分区、360 行；当前 full / incr 作业都写 `dws_age_day` |
| DWD `amount` | 实际 `DECIMAL(12,2)`；`age_group` 已在 DWD 中；data_dictionary 已修正 |
| DWS / ADS 金额 | 实际 `DECIMAL(22,2)`；data_dictionary 已修正 |
| Text2SQL 断言 | `check.py` 已实现唯一性检查；5 条断言与 README / 简历 / 解释文档一致 |
| 调度 | 当前主调度为 DolphinScheduler（增量 → 质量校验，24 秒）；README 已同步 |
| 实时事件时间 | `demo_db.ods_orders` 新增 `event_time DATETIME(3)`（确定性日内时间，同日口径不变）；DWD 携带；事件窗口读 DWD 的 event_time，95 天 watermark bootstrap + 0 元哨兵，90 天 / 931,323,579.76 / 与 ADS 逐日差异 0 |
| DWD 维表 | DWD 直接消费 Kafka 维表流 `dim_users_cdc / dim_products_cdc / dim_region_cdc`（regular join，非 temporal），补齐 category / region_name / age_group；120,322 行全部非空；AI 层不再 join 维表；TM 需 4096m（1728m 会 OOM） |
| AI 离线源 | 从 `warehouse_star` 切到 `warehouse_v2`，显式列投影统一 12 列；schema parity、52 个测试、真实 LLM 10/10 通过 |
| AI 服务工程化 | 多 Key + 按 Key 限流 + JSONL 审计 + 可选自签 HTTPS；测试 22→52；报告 52 passed；限制仍是单进程/本地/自签 |
| 交互式 BI | Streamlit 看板读 `dw_ads` / `rt_dw`；5/5 对账 PASS；90 天历史快照、非实时生产；窗口 DWS 读 event_time |

> 下面 12-06 的条目是历史记录；其中“ODS 不分区”“DWD 只存 double”“DWS 年龄段只覆盖单日”等结论均已被当前状态取代。

## 2026-12-06 · DWS 年龄段表只覆盖单日（历史；当前已 90 分区 / 360 行）

**现象**
`dws_age_day` 只有 4 行，且 4 行全部是 `order_date = 2026-01-15`。
按设计应为 90 天 × 4 个年龄段 = 360 行。

**定位**
- 磁盘检查：`dws_age_day` 只有 1 个分区目录、1 个 parquet 文件
- 同层的 `dws_category_day`、`dws_user_day` 均为 90 个分区，正常
- 结论：DWS 的年龄段这一步只跑过单日，全量从未执行

**处理**
用 DuckDB 从 `dwd_order_detail` join `ods_users` 重算，按 `CASE WHEN` 分 4 段
（18-25 / 26-35 / 36-45 / 46+），`COPY ... PARTITION_BY (order_date)` 重建为 90 个分区。
先落到 `dws_age_day_v2`，校验通过后替换原表（原表保留为 `dws_age_day_bak`）。

**校验**

| 项 | 期望 | 实际 |
|---|---|---|
| 行数 / 天数 | 360 / 90 | 360 / 90 ✓ |
| 每天行数 | 4 | 90 天全部 4 行 ✓ |
| 2026-01-15 四行金额 | 与原表一致 | 一位不差 ✓ |
| 全量 GMV | ≈ 9.31 亿（README 口径） | 9.3132 亿 ✓ |
| 空值 / 负值 | 0 | 0 ✓ |

**遗留（根因未修）**
Spark 作业中的 DWS 步骤仍只处理单日分区，下次全量重跑会再次产出 4 行。
需要补一次真正的全量重跑，或在作业里加「首次全量 + 后续增量」的判断。
本次只补数据，未改作业。

## 2026-12-06 · 文档与实际不一致（历史；当前结论见 12-18 复核）

| 位置 | 原描述 | 实际 |
|---|---|---|
| README / data_dictionary | ODS 按 `order_date` 分 90 个日分区 | ODS 不分区、单文件全量；**DWD** 才是 90 个日分区 |
| data_dictionary | 金额入仓后统一转 `decimal(12,2)` | ODS / DWD 存 `double`，仅 DWS 汇总时 CAST 为 `decimal(18,2)` |
| data_dictionary | DWD 字段含 `age_group` | DWD 无该列，`age_group` 在 DWS 由 `users.age` 派生 |

## 待办

- [ ] Spark 作业补全量重跑逻辑（根因）
- [ ] 评估在 DWD 就改用 `DECIMAL(18,2)`，避免浮点尾数
- [ ] ODS 是否需要分区：若需按日读取上游增量，应改回分区写入

## 2026-12-06 · ODS 混用两种写入模式（历史；warehouse_v2 已统一为按日分区）

**现象**
`ods_orders/` 下同时存在两份数据：

| 路径 | 行数 | 写入时间 | 含义 |
|---|---|---|---|
| `part-00000-...parquet`（顶层） | 100,000 | 2026-11-14 | 全量 |
| `order_date=2026-01-15/part-00000-...parquet` | 1,102 | 2026-11-15 | 单日增量 |

用 `**/*.parquet` 通配读取 → 101,102 行，多出 1,102 行重复
（2026-01-15 当天订单在全量与增量中各存一份）。

**影响**
DWD 建表读的是顶层 `*.parquet`（100,000 行），未受影响。
但任何用 `**` 读 ODS 的下游代码都会重复计数。

**处理**
读取 ODS 统一使用顶层路径：`<layer>/<table>/*.parquet`。
分区目录暂未删除，保留作为证据。

**待定**
ODS 应统一为「全量单文件」还是「按日分区增量」？两种模式并存是重复的根源。
若选分区：删除顶层全量文件，并补齐其余 89 天的分区。
若选全量：删除分区目录，并修正增量作业的写入路径。
