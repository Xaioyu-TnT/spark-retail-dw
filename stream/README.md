# 实时链路（MySQL CDC → Kafka → Flink 分层 DWD / DWS / ADS）

在离线数仓之上补的一条实时链路：MySQL 8.0 的 `ods_orders` / `ods_order_items` 经 Flink CDC
读 binlog 写入 Kafka ODS；Flink SQL 再做 **DWD（双流 join + 消费 Kafka 维表流 + event_time）→
DWS（按日连续聚合）→ ADS**；另有一条 **事件时间 TUMBLE 窗口** 从 DWD 的 `event_time` 出发计算 1 天窗口。

**实测结果**：DWD 120,322 行（含 category / region_name / age_group / event_time）；
DWS / ADS 最终 90 天 GMV 合计 **931,323,579.76**；事件时间窗口同样 90 天、
**931,323,579.76**，与连续聚合逐日差异 0。

## 结果（2026-12-18 实测）

| 层 | 介质 | 结果 |
|---|---|---|
| ODS | Kafka `ods_orders_cdc` / `ods_order_items_cdc` | 100,000 / 200,008 行 |
| DWD | Kafka `dwd_order_detail`（upsert-kafka，PK `order_id,item_id`） | 120,322 行 + 1 条 0 元哨兵；`SUM(amount)` = **931,323,579.76**；90 个日期；含 event_time / 维表字段 |
| DWD（MySQL） | `rt_dw.dwd_order_detail`（JDBC sink，upsert） | 120,322 行；`SUM(amount)` = **931,323,579.76**；维表字段、event_time 均非空 |
| DWS | Kafka `dws_daily_gmv`（upsert-kafka，PK `dt`） | 最终 90 个 `dt`；逐日 GMV 合计 **931,323,579.76** |
| ADS | print + `rt_dw.ads_daily_gmv`（JDBC sink） | 最终 90 个日值；合计 **931,323,579.76**；与 DWD 逐日差异 0 |
| 事件时间窗口 | `rt_dw.dws_daily_gmv_window`（JDBC sink） | 读 DWD 的 `event_time`，1 天 TUMBLE；90 个窗口；合计 **931,323,579.76**；与 DWS 逐日差异 0 |
| 实时维表 CDC | `demo_db.ods_users/products/region` → Flink CDC → `rt_dw.ods_*` + Kafka `dim_*_cdc` | 20,000 / 200 / 6 行；源/目标逐列一致；增删改验证通过 |
| DWD 维表关联 | DWD 直接消费 Kafka 维表流 `dim_users_cdc / dim_products_cdc / dim_region_cdc`（regular join，非 temporal） | 120,322 行 category / region_name / age_group 均非空；AI 层不再临时 join |
| 源库复核 | MySQL `verify.sql` | 90 天日 GMV 与 DWS 逐日一致；最大浮点差 2.8e-08 |
| BI 对账图 | `docs/rt_dashboard.png` | 90 天逐日对齐；最大日差 2.79e-08 元；0 天超阈值 |

一个数字同时验证了四件事：没有丢数、没有重复、join 口径正确、聚合口径正确。

## 架构

```
MySQL 8.0（demo_db：ods_orders 100,000 / ods_order_items 200,008；ods_orders 含 event_time）
      │  Flink CDC 3.4.0（读 binlog，debezium-json）
      ▼
Kafka ODS：ods_orders_cdc / ods_order_items_cdc
      │  stream/dwd_order_detail.sql：双流 join、WHERE paid、amount = quantity * unit_price
      │  维表：直接消费 Kafka dim_users_cdc / dim_products_cdc / dim_region_cdc（regular join）
      │  （dim_cdc.sql 从 demo_db CDC 双写 MySQL rt_dw + Kafka 维表 topic；DWD 补齐 category/region/age_group）
      ▼
Kafka DWD：dwd_order_detail（120,322 行；upsert-kafka，PK order_id,item_id；含 event_time）
      ├──► MySQL DWD：rt_dw.dwd_order_detail（JDBC sink，120,322 行）
      │
      │  stream/dws_ads_daily_gmv.sql：GROUP BY order_date，SUM(amount)；过滤哨兵
      ├──► Kafka DWS：dws_daily_gmv（90 个 dt；upsert-kafka，PK dt）
      └──► ADS：print 日 GMV + MySQL rt_dw.ads_daily_gmv（90 行）
                │
                └── 流批对账：离线 DWD 重算 GMV = 931,323,579.76（一致）

维表支线：
MySQL demo_db.ods_users / ods_products / ods_region
      │  Flink CDC（3 路 source → 3 路 JDBC sink + 3 路 Kafka upsert sink，一个作业）
      ├──► rt_dw.ods_users / ods_products / ods_region（Text2SQL 实时维表视图 / 维表复核）
      └──► Kafka dim_users_cdc / dim_products_cdc / dim_region_cdc
                │
                └──► DWD 流式维表 join（regular join；非 temporal）直接补齐 DWD 维表字段

事件时间窗口：
DWD upsert topic（event_time 已写入；历史快照按主键顺序到达，事件时间顺序是乱的）
      │  WATERMARK 95 天（历史 bootstrap 容忍乱序）+ TUMBLE 1 天
      │  末尾追加 2026-07-15 的 0 元哨兵推进 watermark
      ▼
rt_dw.dws_daily_gmv_window（90 天；与连续聚合逐日差异 0）
```

## 文件

| 文件 | 作用 |
|---|---|
| `cdc_kafka.sql` | MySQL `ods_orders` → Kafka `ods_orders_cdc`（ODS） |
| `cdc_order_items.sql` | MySQL `ods_order_items` → Kafka `ods_order_items_cdc`（ODS） |
| `dwd_order_detail.sql` | Kafka ODS 双流 join、过滤 paid、消费 Kafka 维表流（regular join）、带 event_time → Kafka DWD + MySQL DWD |
| `dws_ads_daily_gmv.sql` | Kafka DWD → DWS（按日 upsert）+ ADS（print + MySQL 日 GMV）；过滤 0 元哨兵 |
| `gmv_job.sql` | 一步版老链路（直接读 ODS → 按日 GMV → print）；用于对照，**不要和分层版同时跑** |
| `cdc_test.sql` | 连通性冒烟测试：只读 `ods_orders` 直接 print，不经过 Kafka |
| `mysql_ddl.sql` | 源库两张表的 DDL；`ods_orders` 新增 `event_time DATETIME(3)` |
| `backfill_event_time.py` | 给已有 `demo_db.ods_orders` 加列并按 `order_date + hash(order_id)` 回填确定性日内时间；幂等 |
| `rt_mysql_ddl.sql` | 实时层 MySQL 落地表的 DDL：`rt_dw.dwd_order_detail`（含 event_time + 维表字段 / age_group） / `rt_dw.ads_daily_gmv` |
| `verify.sql` | 源库侧的 90 天 GMV / 行数复核 SQL |
| `verify_rt_mysql.sql` | 实时层 MySQL 落地复核：行数、总额、DWD/ADS 逐日差异 |
| `rt_dims_ddl.sql` | 维表 CDC 建表：`demo_db` 源维表 + `rt_dw` 目标维表（2 库 × 3 表） |
| `load_dims.py` | 离线 parquet → `demo_db` 三维表（幂等）；自动执行维表 DDL 并逐行复核 |
| `dim_cdc.sql` | 3 个 MySQL CDC source → 3 个 JDBC sink + 3 个 Kafka upsert sink（一个作业：`rt_dw.ods_*` + `dim_*_cdc`） |
| `verify_dims.sql` | 维表行数、逐列差异、CRC32 指纹与增量验证 SQL |
| `dws_daily_gmv_window.sql` | 事件时间窗口：读 DWD upsert topic 的 `event_time`，95 天 watermark + 1 天 TUMBLE，写 `rt_dw.dws_daily_gmv_window` |
| `event_time_flush.py` | 输出 key\|value 格式的 0 元哨兵，推送到 DWD topic 以关闭最后一天窗口 |
| `rt_window_ddl.sql` | 事件时间窗口结果表的 DDL |
| `verify_window.sql` | 事件时间窗口结果复核：90 天 / 总额 / 与 DWS 逐日差异 |
| `realtime_dashboard.py` | 实时 vs 离线日 GMV 对账 BI 看板（读两张 GMV 表并校验） |
| `interactive_bi.py` | Streamlit + Plotly 交互式 BI（趋势/差值/品类/年龄/筛选/健康校验/降级） |
| `requirements_bi.txt` / `BI_README.md` | 交互式 BI 的独立依赖与启动/口径/验证说明 |
| `../scripts/realtime_quality_gate.py` | 实时链路自动质量门：源库 / DWD / ADS / 事件窗口 / 维表 CDC 共 34 项硬校验 |

## 环境

- **Flink**：1.20.6（Java 17），standalone；`conf/config.yaml` 里 `numberOfTaskSlots: 8`、
  `taskmanager.memory.process.size: 4096m`（当前测试环境；DWD 流式维表 regular join 在默认 1728m 下会 OOM）
- **Flink connector jar**（放在 `~/flink-1.20.6/lib`）：
  - `flink-sql-connector-mysql-cdc-3.4.0.jar`
  - `mysql-connector-j-8.4.0.jar`
  - `flink-sql-connector-kafka-3.4.0-1.20.jar`
  - `flink-connector-jdbc-3.3.0-1.20.jar`（DWD/ADS/维表/窗口落 MySQL 用，Maven Central 可下）
- **MySQL 落地库**：`rt_dw`，表 `dwd_order_detail`、`ads_daily_gmv`、`ods_users`、`ods_products`、
  `ods_region`、`dws_daily_gmv_window`；JDBC sink 用 `cdc` 用户
  - DWD/ADS/维表/窗口的 MySQL sink 都是 upsert（表有主键），重跑最终值不变
- **MySQL**：8.0.46，数据库 `demo_db`，用户 `cdc@'%'` 使用 `mysql_native_password`（demo 密码 `123456`）
  - 注意：MySQL 8.4 移除了 `SHOW MASTER STATUS`，CDC 连接器会启动失败；本链路固定在 8.0
- **Kafka**：容器名 `kafka`，镜像 `apache/kafka:latest`，端口 `9092`
- **Checkpoint**：`stream/*.sql` 里使用 `file:///home/data/flink-checkpoints`
- **slot 数**：基础分层 = 2 个 CDC + 1 个 DWD + 1 个 DWS/ADS = **4 个作业**；加维表 CDC（1 个）
  和事件时间窗口（1 个）后合计 6 个作业。当前集群 **8 个 slot**，留 2 个余量；
  一步版老链路是 3 个作业。老链路与分层版二选一，不要同时跑

## 跑起来

```bash
# 0) 如果还没有 Kafka（已有容器可跳过）
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_HEAP_OPTS="-Xmx512m -Xms512m" apache/kafka:latest

# 1) 给源表加 event_time（幂等；已有 event_time 也会重算回填）
~/sparkenv/bin/python stream/backfill_event_time.py

# 2) 先准备维表：load_dims.py 灌 demo_db；dim_cdc 双写 rt_dw + Kafka 维表 topic
#    DWD 直接消费 Kafka 维表流，必须等 dim_users_cdc/dim_products_cdc/dim_region_cdc 到 20,000/200/6
~/projects/text2sql/.venv/bin/python stream/load_dims.py
# 起 Flink（TaskManager 4GB）；若还没有 dim_*_cdc 三个 topic，先建 compact topic：
for t in dim_users_cdc dim_products_cdc dim_region_cdc; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1 \
    --config cleanup.policy=compact
done
~/flink-1.20.6/bin/start-cluster.sh
~/flink-1.20.6/bin/sql-client.sh -f stream/dim_cdc.sql
# 等三个 Kafka 维表 topic offset 到 20,000 / 200 / 6，再提交 DWD

# 3) 建 rt_dw 落地表（DWD + ADS）和 topic：ODS 两个；DWD / DWS 两个用 compact
docker exec -i mysql8 mysql -uroot -p123456 < stream/rt_mysql_ddl.sql
for t in ods_orders_cdc ods_order_items_cdc; do
  docker exec -i kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done
for t in dwd_order_detail dws_daily_gmv; do
  docker exec -i kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1 \
    --config cleanup.policy=compact
done

# 4) 提交链路（在仓库根目录；如果 ODS topic 已有数据，前两个 CDC 作业可跳过）
cd ~/spark-retail-dw
~/flink-1.20.6/bin/sql-client.sh -f stream/cdc_kafka.sql
~/flink-1.20.6/bin/sql-client.sh -f stream/cdc_order_items.sql
# 等 ODS 两个 topic 的 offset 到 100,000 / 200,008，再提交 DWD
~/flink-1.20.6/bin/sql-client.sh -f stream/dwd_order_detail.sql
# 等 dwd_order_detail 的 offset 到 120,322（DWD 完成；注意不要重提 CDC 造成重复快照）
# 提交连续 DWS/ADS 与事件时间窗口；两者都读同一个 DWD upsert topic
~/flink-1.20.6/bin/sql-client.sh -f stream/dws_ads_daily_gmv.sql
~/flink-1.20.6/bin/sql-client.sh -f stream/dws_daily_gmv_window.sql

# 5) 向 DWD topic 追加一条 0 元哨兵，推进事件时间 watermark（只发一次）
~/sparkenv/bin/python stream/event_time_flush.py | docker exec -i kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic dwd_order_detail --property parse.key=true --property "key.separator=|"

# 6) 看输出 / 验证
docker exec -i mysql8 mysql -uroot -p123456 < stream/verify_window.sql
~/sparkenv/bin/python scripts/realtime_quality_gate.py
```

排障时先跑 `stream/cdc_test.sql`，确认 MySQL CDC 能连上再查 Kafka / join。

取消作业：

```bash
~/flink-1.20.6/bin/flink list
for id in $(~/flink-1.20.6/bin/flink list | grep -o '[0-9a-f]\{32\}'); do
  ~/flink-1.20.6/bin/flink cancel $id
done
```

重跑分层：先取消 DWD / DWS/ADS / 事件窗口作业，删 `dwd_order_detail`、`dws_daily_gmv` 两个 topic，
再按上面顺序重提；upsert-kafka 会按主键覆盖，最终值不变，不删 topic 则 changelog 计数会叠加。
事件窗口每次重跑要重新发一次 0 元哨兵（记在 DWD topic 里；不要重复发）。

从头重跑（包含 CDC）：先取消全部作业，删除 `ods_orders_cdc`、`ods_order_items_cdc`、`dwd_order_detail`、
`dws_daily_gmv`、以及三个 `dim_*_cdc` 维表 topic，清空 checkpoint 目录 `/home/data/flink-checkpoints`，
重新建 topic；先起 dim CDC 并等三个维表 topic 到 20,000 / 200 / 6，再按 CDC → DWD → DWS/ADS +
事件窗口 → 哨兵的顺序提交。不要在旧 ODS topic 上直接重提 CDC，否则会追加第二份全量快照（坑 7）。
DWD 直接消费 `dim_*_cdc` 维表流；重跑前确保维表 CDC 先完成任务。TaskManager 需要 4GB 内存
（`taskmanager.memory.process.size: 4096m`），1.7GB 下流式维表 regular join 会 OOM。

## 冷启动/重启（一键脚本）

VM 重启后 Flink 集群和 BI 不会自启；已有 topic 和 MySQL 数据还在时，不需要从零重建，直接补起服务和缺失的作业即可：

```bash
cd ~/spark-retail-dw
bash scripts/start_realtime.sh
```

脚本做的事（幂等）：

1. Flink 集群没起就 `start-cluster.sh`；BI 健康检查不是 200 就启动 Streamlit；
2. 按顺序补缺失作业：dim CDC → CDC orders → CDC order_items → DWD → DWS/ADS → 事件窗口；
3. 等 dim topic 到 20,000/200/6、ODS topic 到 100,000/200,008、DWD 表 120,322、ADS/窗口 90；窗口为 0 时会补发 2026-07-15 的 0 元哨兵（`docker exec -i`）；
4. 最后检查 RUNNING 作业数 = 6 并跑质量门（34/34）。

判重用 Flink REST `/jobs/overview`（RUNNING/RESTARTING/CREATED 都算已存在）；非交互 shell 里 `flink list` 的输出/管道偶尔不可靠，曾因此误起过重复 dim 作业，已改成 REST 并复测。脚本**不删 topic、不清表**；从零重建仍按上面的“跑起来”删 topic/group 后重来。

2026-12-19 实测：停掉 Flink 集群 + BI → 执行脚本 → 6 个作业 RUNNING、DWD/ADS/窗口 120,322/90/90、BI 200、质量门 34/34。

### 维表变更后的 DWD 行更新 / 幂等验证

12/19 对源维表做了一次可还原的改动：`demo_db.ods_products` 的 `product_id=1` 从 `服饰` 改成 `测试类`，等待约 2 个 checkpoint（约 8 秒）：

- `rt_dw.ods_products` 和 Kafka 维表流同步为 `测试类`；
- DWD 中 `product_id=1` 的 614 行全部更新为 `测试类`，DWD 总行数仍 **120,322**、GMV 仍 **931,323,579.76**；
- 品类分布：`服饰` 24,010→23,396、`测试类` 0→614；ADS / 事件窗口仍 90 行且合计不变；
- 质量门仍 **34/34**（说明 regular join 的维表变更重发已被 upsert 吸收，没有重复行）。

之后把 `category` 还原为 `服饰`，约 8 秒后 DWD 的 614 行回到 `服饰`、`测试类` 0 行、品类分布恢复，质量门仍 **34/34**。DWD topic offset 因更新重发继续增长（约 541,105），同样以表行数/质量门为准。

## 对账与验证

1. **DWD**：`dwd_order_detail` 有 **120,322** 行（MySQL）；`SUM(amount)` = **931,323,579.76**；90 个日期。
   与离线 DWD 的 paid 明细行数 120,322 一致；DWD 已带 `category`、`region_name`、`age_group`、`event_time`，
   四列均无空值。干净重建后 DWD Kafka topic 另含 1 条 0 元哨兵，共 120,323 条；如果作业被取消/重启或主题被重放，Upsert 幂等会保证 DWD 表仍为 120,322 行，但 topic offset 会继续增长（12/19 多次重启/故障恢复后已到 536,835；DWD 单次取消重启测试后为 240,645），以表行数和质量门为准。
2. **DWS**：`dws_daily_gmv` 的 120,322 条 changelog 更新合并后是 90 个 `dt` 键，逐日 GMV 合计 931,323,579.76。
3. **ADS**：print 输出的 changelog 形态是 `+I / -U / +U`；取每个 `dt` 最后一次 `+U/+I`，90 个日值求和
   = **931,323,579.76**。不要把中间更新行全部加总。
4. **源库复核**：在 MySQL 里执行 `verify.sql`，直接 join 源表同样得到 931,323,579.76；
   90 天逐日与 DWS 对比，最大绝对差 2.8e-08（浮点精度）。
5. **离线对账**：离线 DWD 重算 GMV = 931,323,579.76，与实时一分不差。
6. **MySQL 落地**：`rt_dw.dwd_order_detail` 120,322 行、`SUM(amount)` = 931,323,579.76；
   `rt_dw.ads_daily_gmv` 90 行、合计 931,323,579.76；DWD 按日与 ADS 逐日差异 0。
   Text2SQL 的实时数据源就直接读 `rt_dw.dwd_order_detail`，离线源用 `warehouse_v2`，两边统一 12 列（见 `ai/README.md`）。
7. **事件时间窗口**：`rt_dw.dws_daily_gmv_window` 90 个 `dt`、合计 931,323,579.76；
   与 `ads_daily_gmv` 逐日差异 0；`window_start/window_end` 是每天 00:00:00 到次日
   00:00:00（1 天滚动窗口）。它读取 DWD topic 里的 `event_time`（不是 `order_date` 回放）；
   末尾 2026-07-15 的 0 元哨兵只用于推进 watermark，窗口输出按 `dt < 2026-04-01` 过滤。
8. **DWD 维表字段**：`category` / `region_name` / `age_group` 由 DWD 直接消费 Kafka 维表流
   `dim_users_cdc / dim_products_cdc / dim_region_cdc`（dim CDC 双写；regular join，非 temporal），
   120,322 行全部非空；AI 层不再临时 join 维表。1728m TaskManager 下该 join 会 OOM；4096m 实测通过。
9. **BI 对账**：`docs/rt_dashboard.png` 读 `dw_ads.daily_gmv` 与 `rt_dw.ads_daily_gmv`，
   校验 90 天对齐、两边总额 931,323,579.76、最大日差 2.79e-08 元（容差 0.01 元）、
   超阈值天数 0；另有 `docs/rt_dashboard.csv` 可审计。
10. **实时维表 CDC**：`demo_db.ods_users` / `ods_products` / `ods_region` 经 Flink CDC 落到
    `rt_dw` 同名表；行数 20,000 / 200 / 6，逐行逐列差异 0，CRC32 内容指纹两侧相同；
    增量（update / insert / delete）验证通过并已还原。

`verify.sql` 的行数与 GMV 预期：

```
orders  100000
items   200008
paid_gmv 931323579.76
event_time_days 90
event_time_nulls 0
event_time_bad_date 0
```

## 事件时间窗口（真实 event_time + watermark + TUMBLE）

`demo_db.ods_orders` 已增加 `event_time DATETIME(3)`（由 `backfill_event_time.py` 按
`order_date + (order_id*7919 mod 86400) 秒` 回填；日内时间，同日汇总口径不变）。
DWD 把它带进 `dwd_order_detail`，事件时间窗口作业直接读 DWD upsert topic，不再按日期排序回放：

- `WATERMARK FOR ts AS ts - INTERVAL '95' DAY`：历史 90 天快照是 CDC 按主键顺序写入的，
  事件时间到达顺序是乱的；95 天延迟保证 bootstrap 阶段没有“迟到数据”被丢弃。
- `TUMBLE(..., INTERVAL '1' DAY)`：按事件时间切成 90 个日窗口，结果写 `rt_dw.dws_daily_gmv_window`。
- 末尾追加一条 **2026-07-15 的 0 元哨兵**（`stream/event_time_flush.py`），使 watermark 越过
  2026-04-01，关闭 3 月 31 日窗口；哨兵本身落在 7 月 15 日窗口，被 `dt < 2026-04-01` 过滤。
- 主 DWS 连续聚合也过滤 `order_id > 0`，所以哨兵不会进入 `ads_daily_gmv`。

```bash
# DWD 全部写完（offset 120,322）后，启动事件窗口作业
~/flink-1.20.6/bin/sql-client.sh -f stream/dws_daily_gmv_window.sql

# 向 DWD topic 发一次哨兵（key|value 格式）
~/sparkenv/bin/python stream/event_time_flush.py | docker exec -i kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic dwd_order_detail --property parse.key=true --property "key.separator=|"

# 验证（应 90 天、931,323,579.76、与 ads_daily_gmv 差异 0）
docker exec -i mysql8 mysql -uroot -p123456 < stream/verify_window.sql
```

当前实测：`dws_daily_gmv_window` 90 个 `dt`、合计 **931,323,579.76**；与 `ads_daily_gmv`
逐日差异 0；`window_start/window_end` 为每天 00:00:00 到次日 00:00:00。

> 边界：`event_time` 是历史快照上补的确定性日内时间，不是线上埋点；95 天 watermark 是为
> 历史 bootstrap 的乱序做的容忍。真实线上增量流应把 watermark 调小到分钟级，并接入业务
> 事件时间与迟到/乱序处理。DWD topic 每次 bootstrap 只允许追加一次哨兵，重跑前删 topic。

## 实时维表 CDC

```bash
# 1) 建源/目标维表并从离线 parquet 灌数（约 0.5s；幂等）
~/projects/text2sql/.venv/bin/python stream/load_dims.py

# 2) 提交一个 Flink 作业：3 个 mysql-cdc source → 3 个 JDBC sink
~/flink-1.20.6/bin/sql-client.sh -f stream/dim_cdc.sql

# 3) 复核（在仓库根目录执行；必须带 utf8mb4）
docker exec -i mysql8 mysql --default-character-set=utf8mb4 -uroot -p123456 \
  < stream/verify_dims.sql
```

源库是 `demo_db`；目标为 `rt_dw.ods_users` / `ods_products` / `ods_region`。`load_dims.py`
先校验离线 parquet 行数/主键再灌数，使用逐表事务 `DELETE + INSERT`（会产生行级 binlog），
可重复运行。`dim_cdc.sql` 里三个 source 使用固定 `server-id` 7101/7102/7103，重提之前必须
先取消旧作业（否则 server id 会占用）。维表的 `price` 用 `DECIMAL(10,2)`；离线是 DOUBLE，
但 200/200 行转换无误差；`dim_cdc.sql` 同时写 `rt_dw.ods_*` 和 Kafka `dim_*_cdc`；
DWD 直接消费 Kafka 维表流（regular join，非 temporal）补齐 DWD 维表字段；
`ai/db.py` 的实时 DWD 视图直接读 `rt_dw.dwd_order_detail`（不再临时 join 维表）。

## 实时 BI 看板

```bash
# 读 dw_ads.daily_gmv 与 rt_dw.ads_daily_gmv；校验通过才会生成 PNG
~/sparkenv/bin/python stream/realtime_dashboard.py \
  --out docs/rt_dashboard.png --csv docs/rt_dashboard.csv
```

当前结果：90 天对齐；两边总额均 931,323,579.76；最大日差 2.79e-08 元；差异天数 0。
看板见 [docs/rt_dashboard.png](../docs/rt_dashboard.png)。

### 交互式 BI 看板（Streamlit + Plotly）

在同一个 `spark-retail-dw` 上新增的只读看板：读离线 `dw_ads` 与实时 `rt_dw`，展示
90 天趋势、离线 vs 实时日差、品类排行、年龄结构、KPI、日期范围/实时口径/结构口径筛选、
5 项健康校验与自动降级；页面有「快照 · 非实时生产」标注。核心 3 项校验不通过时会停止出图，
窗口 DWS / 区间结构不可用或对账不过时自动降级为 ADS 全量口径。

```bash
# 独立 venv（不污染 ai/）
python3 -m venv /home/data/bi_env
/home/data/bi_env/bin/pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r stream/requirements_bi.txt
/home/data/bi_env/bin/streamlit run stream/interactive_bi.py \
  --server.port 8501 --server.address 0.0.0.0 --server.headless true \
  --browser.gatherUsageStats false
```

实测：核心 3 项 + 增强 2 项均 PASS；离线/实时/窗口 90 天、931,323,579.76、最大日差约 2.98e-08 元；
详情见 [stream/BI_README.md](BI_README.md)、[docs/interactive_bi.md](../docs/interactive_bi.md)；
截图见 [docs/interactive_bi.png](../docs/interactive_bi.png)。

## 自动质量门

```bash
# 实时链路全量复核：源库 / DWD / ADS / 事件时间窗口 / 维表 CDC
~/sparkenv/bin/python scripts/realtime_quality_gate.py
```

当前实测 **34/34 PASS**，退出码 0。覆盖：

- 源库：orders 100,000、items 200,008、paid 明细 120,322、paid 订单 60,200、paid GMV 931,323,579.76、90 天；源表 event_time 90 天、空值/错日 0
- DWD：行数 / 主键去重 / 订单数 / GMV / 日期数；event_time 空值 / event_time 与 order_date 错日 / 维表字段（category、region_name、age_group）空值
- ADS：90 行 / 90 天 / GMV；DWD↔ADS 日期集合与逐日 GMV 差异
- 事件时间窗口：90 行 / 90 天 / GMV；窗口↔ADS 日期集合与逐日 GMV 差异
- 维表 CDC：20,000 / 200 / 6 行，源/目标内容指纹一致

退出码约定：0 通过；1 有校验失败；2 连接或查询出错。适合接到定时任务做质量门，输出日志即可。

## 踩过的坑

| # | 现象 | 根因 | 解法 |
|---|---|---|---|
| 1 | CDC 启动报 `SHOW MASTER STATUS` 语法错 | MySQL 8.4 移除了该语句（改为 `SHOW BINARY LOG STATUS`），当时 CDC 连接器还在发旧命令 | 降级到 MySQL 8.0 |
| 2 | `Public Key Retrieval is not allowed` | MySQL 8 默认 `caching_sha2_password`，连接器拉不到 RSA 公钥 | 建 `cdc@'%'` 并改成 `mysql_native_password` |
| 3 | timezone offset 校验失败；event_time 写入 MySQL 少 8 小时 | MySQL 是 UTC，Flink 默认 Asia/Shanghai；JDBC sink 用 `serverTimezone=UTC` 会把本地 TIMESTAMP 转 UTC | CDC source 加 `server-time-zone='UTC'`；DWD 作业加 `table.local-time-zone='Asia/Shanghai'`，MySQL sink 用 `serverTimezone=Asia/Shanghai` |
| 4 | 第二个作业一直 RESTARTING | 只有 1 个 slot | `config.yaml` 的 `numberOfTaskSlots` 改成 4，重启集群 |
| 5 | `ClassNotFoundException: KafkaSink` | jar 加了但没重启 / 旧 TaskManager 残留 | stop-cluster，清残留进程，再 start-cluster |
| 6 | join 报 state 超限；DWD 流式维表 join 后 TaskManager OOM | 默认 checkpoint 在 JM 内存；TM 默认 1728m 装不下 regular join 状态 | checkpoint 改 filesystem；`taskmanager.memory.process.size` 提到 4096m 后通过 |
| 7 | 总 GMV 偏大 24 倍 | 取消重提 → 重新做全量快照 → topic 多份数据 | 删 topic，只重提一次 CDC，等快照完成后再跑 join |
| 8 | `flink cancel` 报 cannot parse JobID | 手打的 ID 少了位（31 vs 32） | 用 `grep -o '[0-9a-f]\{32\}'` 自动抓 |
| 9 | 分层时 upsert-kafka 源配 `scan.startup.mode` 报 Unsupported options | upsert-kafka 源固定从最早 offset 消费，不支持该配置 | 删掉该配置；重置时删 topic / 清 checkpoint |
| 10 | 事件时间窗口最后一天不输出；或哨兵“发了”但 offset 没变 | 最大事件时间到 03-31，watermark 不越过最后窗口；重建脚本里 `docker exec` 少了 `-i`，管道 stdin 没接进 console producer | 向 DWD topic 追加 2026-07-15 的 0 元哨兵（命令必须用 `docker exec -i`）；干净重建后确认 DWD topic offset 从 120,322 变 120,323；若发生过重放，以“本次 +1”和表行数为准；SQL 按 dt < 2026-04-01 过滤哨兵窗口 |
| 11 | 手工 UPDATE 维表中文出现乱码 | docker 内 mysql 客户端默认连接字符集不是 utf8mb4，中文被按 latin1 写入，CDC 如实同步了乱码 | 运维 SQL 加 `--default-character-set=utf8mb4`；`load_dims.py` 和 JDBC sink 本身是 UTF-8 |

## 当前边界 / 下一步

- 当前 **DWD / DWS 已落 Kafka**，**DWD / ADS / 事件窗口 / 维表已落 MySQL**（`rt_dw`），ADS 同时保留 print 便于对账。
- 主 `dws_ads_daily_gmv.sql` 的按日 `GROUP BY` 仍是**连续聚合**；另有
  **事件时间窗口** `dws_daily_gmv_window.sql`，读 DWD 的 `event_time`，用 watermark + 1 天 TUMBLE，
  结果与连续聚合逐日一致。`event_time` 是历史快照上补的确定性日内时间，不是线上埋点；
  95 天 watermark 是为快照乱序做的 bootstrap 容忍，真实线上增量流应改为分钟级。
- 实时维表 CDC 已落地到 `rt_dw` + Kafka `dim_*_cdc`（`dim_cdc.sql` 一个作业三路双写）；离线源维表由
  `load_dims.py` 初始化，增删改靠 Flink CDC 持续同步。DWD 直接消费 Kafka 维表流，用 regular join
  补齐 `category / region_name / age_group`；AI 层不再临时 join。**这是 regular stream join，不是
  temporal join**：维表变更会触发 DWD 对应行重新输出（upsert 覆盖），不是按事件时间对齐历史版本；
  当前路径需要 TaskManager 4GB（默认 1728m 会 OOM）。
- 实时 vs 离线的静态对账看板 + 交互式 Streamlit 看板均已交付（只读、历史快照、非实时生产）；
  下一步可做真实业务事件时间接入、把 regular join 升级为 temporal join（需版本化维表）、
  以及看板认证/告警/生产部署。
- **故障恢复边界**：12/19 已验证 VM 重启冷启动、DWD 作业取消/重启、DWS 与事件窗口作业取消/重启后，
  表数据都保留、质量门 34/34。SQL 里已配置 5s checkpoint（filesystem `file:///home/data/flink-checkpoints`），
  当前 6 个作业都有完成的 checkpoint；但**手工取消后从 SQL 新提交的作业不会自动读旧 checkpoint**
  （REST 显示 `restored=0`），此时数据保留靠的是 Kafka consumer group offset + MySQL upsert 幂等，
  窗口/聚合内存状态没有恢复。
- **savepoint 状态级恢复（窗口 / DWS / DWD 均已实测）**：`flink stop --savepointPath file:///home/data/flink-savepoints <job-id>`
  → 在对应 SQL 前加 `SET 'execution.savepoint.path' = 'file:///home/data/flink-savepoints/savepoint-...';`
  重新提交 → 新作业 REST 显示 **`restored=1`**，恢复后均 **6 作业、DWD/ADS/窗口 120,322/90/90、质量门 34/34、BI 200**：
  - 窗口：`savepoint-b1d25e-98d9b60bb701`；DWS：`savepoint-e40b2d-d922ad80695b`；DWD：`savepoint-12e27a-2072c6800598`。
  - DWD 恢复后出现过 **1 次瞬态 checkpoint 失败**（`failed=1`），随后连续 checkpoint 成功、Flink root exception 为空，作业保持 RUNNING；这不是“无失败”的完美记录，但数据/质量门/作业状态正常。
- **自动故障重启（TaskManager 被杀）已实测**：kill 掉唯一 TaskManager → 6 个作业进入 RESTARTING/FINISHED；用 `taskmanager.sh start` 拉起新 TM 后约 10 秒 6 个作业自动恢复 RUNNING。REST 显示各作业 `restored>0`（窗口 7、DWD 7、DWS 7、dim 18、CDC orders/items 6），DWD/DWS/CDC items 各有少量瞬态 checkpoint 失败（分别 2/1/1），后续 checkpoint 继续完成；表仍 120,322/90/90、质量门 34/34、BI 200。即：**自动故障重启可以从 checkpoint 恢复，但不是“零失败”**；手工取消后不带 savepoint 重新提交仍是 `restored=0`，不能和自动/savepoint 恢复混为一谈。
