# 实时链路（MySQL CDC → Kafka → Flink 分层 DWD / DWS / ADS）

在离线数仓之上补的一条实时链路：MySQL 8.0 的 `ods_orders` / `ods_order_items` 经 Flink CDC
读 binlog 写入 Kafka ODS；Flink SQL 再做 **DWD（明细）→ DWS（按日汇总）→ ADS（报表输出）**。

**实测结果**：DWD 120,322 行；DWS / ADS 最终 90 天 GMV 合计 **931,323,579.76**，与离线 DWD
重算结果完全一致。

## 结果（2026-12-17 ~ 12-18 实测）

| 层 | 介质 | 结果 |
|---|---|---|
| ODS | Kafka `ods_orders_cdc` / `ods_order_items_cdc` | 100,000 / 200,008 行 |
| DWD | Kafka `dwd_order_detail`（upsert-kafka，PK `order_id,item_id`） | 120,322 行；`SUM(amount)` = **931,323,579.76**；90 个日期 |
| DWD（MySQL） | `rt_dw.dwd_order_detail`（JDBC sink，upsert） | 120,322 行；`SUM(amount)` = **931,323,579.76** |
| DWS | Kafka `dws_daily_gmv`（upsert-kafka，PK `dt`） | 最终 90 个 `dt`；逐日 GMV 合计 **931,323,579.76** |
| ADS | print + `rt_dw.ads_daily_gmv`（JDBC sink） | 最终 90 个日值；合计 **931,323,579.76**；与 DWD 逐日差异 0 |
| 事件时间窗口 | `rt_dw.dws_daily_gmv_window`（JDBC sink） | 90 个 1 天 TUMBLE 窗口；合计 **931,323,579.76**；与 DWS 逐日差异 0 |
| 实时维表 CDC | `demo_db.ods_users/products/region` → Flink CDC → `rt_dw.ods_*` | 20,000 / 200 / 6 行；源/目标逐列一致；增删改验证通过 |
| 源库复核 | MySQL `verify.sql` | 90 天日 GMV 与 DWS 逐日一致；最大浮点差 2.8e-08 |
| BI 对账图 | `docs/rt_dashboard.png` | 90 天逐日对齐；最大日差 2.79e-08 元；0 天超阈值 |

一个数字同时验证了四件事：没有丢数、没有重复、join 口径正确、聚合口径正确。

## 架构

```
MySQL 8.0（demo_db：ods_orders 100,000 / ods_order_items 200,008）
      │  Flink CDC 3.4.0（读 binlog，debezium-json）
      ▼
Kafka ODS：ods_orders_cdc / ods_order_items_cdc
      │  stream/dwd_order_detail.sql：双流 join、WHERE paid、amount = quantity * unit_price
      ▼
Kafka DWD：dwd_order_detail（120,322 行；upsert-kafka，PK order_id,item_id）
      ├──► MySQL DWD：rt_dw.dwd_order_detail（JDBC sink，120,322 行）
      │
      │  stream/dws_ads_daily_gmv.sql：GROUP BY order_date，SUM(amount)
      ├──► Kafka DWS：dws_daily_gmv（90 个 dt；upsert-kafka，PK dt）
      └──► ADS：print 日 GMV + MySQL rt_dw.ads_daily_gmv（90 行）
                │
                └── 流批对账：离线 DWD 重算 GMV = 931,323,579.76（一致）

维表支线：
MySQL demo_db.ods_users / ods_products / ods_region
      │  Flink CDC（3 路 source → 3 路 JDBC sink，一个作业）
      ▼
rt_dw.ods_users / ods_products / ods_region（Text2SQL 实时维表，列/主键与源表一致）

事件时间窗口：
dwd_order_event_replay（按 order_date 排序的 120,323 条回放）
      │  TUMBLE 1 天 + watermark → rt_dw.dws_daily_gmv_window（90 天）
```

## 文件

| 文件 | 作用 |
|---|---|
| `cdc_kafka.sql` | MySQL `ods_orders` → Kafka `ods_orders_cdc`（ODS） |
| `cdc_order_items.sql` | MySQL `ods_order_items` → Kafka `ods_order_items_cdc`（ODS） |
| `dwd_order_detail.sql` | Kafka ODS 双流 join、过滤 paid → Kafka DWD + MySQL DWD（两路 sink） |
| `dws_ads_daily_gmv.sql` | Kafka DWD → DWS（按日 upsert）+ ADS（print + MySQL 日 GMV） |
| `gmv_job.sql` | 一步版老链路（直接读 ODS → 按日 GMV → print）；用于对照，**不要和分层版同时跑** |
| `cdc_test.sql` | 连通性冒烟测试：只读 `ods_orders` 直接 print，不经过 Kafka |
| `mysql_ddl.sql` | 源库两张表的 DDL（与 VM 上实际 MySQL 表一致） |
| `rt_mysql_ddl.sql` | 实时层 MySQL 落地表的 DDL：`rt_dw.dwd_order_detail` / `rt_dw.ads_daily_gmv` |
| `verify.sql` | 源库侧的 90 天 GMV / 行数复核 SQL |
| `verify_rt_mysql.sql` | 实时层 MySQL 落地复核：行数、总额、DWD/ADS 逐日差异 |
| `rt_dims_ddl.sql` | 维表 CDC 建表：`demo_db` 源维表 + `rt_dw` 目标维表（2 库 × 3 表） |
| `load_dims.py` | 离线 parquet → `demo_db` 三维表（幂等）；自动执行维表 DDL 并逐行复核 |
| `dim_cdc.sql` | 3 个 MySQL CDC source → 3 个 JDBC sink（一个作业，`rt_dw.ods_*`） |
| `verify_dims.sql` | 维表行数、逐列差异、CRC32 指纹与增量验证 SQL |
| `dws_daily_gmv_window.sql` | 事件时间窗口：读按日期排序的回放 topic，1 天 TUMBLE + watermark，写 `rt_dw.dws_daily_gmv_window` |
| `window_replay.py` | 从 `rt_dw.dwd_order_detail` 生成按日期排序的 JSONL 回放文件（含 4/1 哨兵） |
| `rt_window_ddl.sql` | 事件时间窗口结果表的 DDL |
| `verify_window.sql` | 事件时间窗口结果复核：90 天 / 总额 / 与 DWS 逐日差异 |
| `realtime_dashboard.py` | 实时 vs 离线日 GMV 对账 BI 看板（读两张 GMV 表并校验） |
| `../scripts/realtime_quality_gate.py` | 实时链路自动质量门：源库 / DWD / ADS / 事件窗口 / 维表 CDC 共 29 项硬校验 |

## 环境

- **Flink**：1.20.6（Java 17），standalone；`conf/config.yaml` 里 `numberOfTaskSlots: 8`（当前测试环境）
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

# 1) 建 rt_dw 落地表（DWD + ADS）和 topic：ODS 两个；DWD / DWS 两个用 compact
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

# 2) 起 Flink（standalone）
~/flink-1.20.6/bin/start-cluster.sh
jps    # 应看到 JobManager（StandaloneSessionClusterEntrypoint）+ TaskManager

# 3) 提交链路（在仓库根目录；如果 ODS topic 已有数据，前两个 CDC 作业可跳过）
cd ~/spark-retail-dw
~/flink-1.20.6/bin/sql-client.sh -f stream/cdc_kafka.sql
~/flink-1.20.6/bin/sql-client.sh -f stream/cdc_order_items.sql
# 等 ODS 两个 topic 的 offset 到 100,000 / 200,008，再提交 DWD
~/flink-1.20.6/bin/sql-client.sh -f stream/dwd_order_detail.sql
# 等 dwd_order_detail 的 offset 到 120,322，再提交 DWS / ADS
~/flink-1.20.6/bin/sql-client.sh -f stream/dws_ads_daily_gmv.sql

# 4) 看 ADS print 输出
tail -f ~/flink-1.20.6/log/flink-data-taskexecutor-0-ubuntu-data.out
```

排障时先跑 `stream/cdc_test.sql`，确认 MySQL CDC 能连上再查 Kafka / join。

取消作业：

```bash
~/flink-1.20.6/bin/flink list
for id in $(~/flink-1.20.6/bin/flink list | grep -o '[0-9a-f]\{32\}'); do
  ~/flink-1.20.6/bin/flink cancel $id
done
```

重跑分层：先取消 DWD / DWS/ADS 作业，删 `dwd_order_detail` 与 `dws_daily_gmv` 两个 topic，再按上面顺序重提；
upsert-kafka 会按主键覆盖，最终值不变，不删 topic 则 changelog 计数会叠加。

从头重跑（包含 CDC）：先取消全部作业，删除 `ods_orders_cdc`、`ods_order_items_cdc`、`dwd_order_detail`、
`dws_daily_gmv` 四个 topic，清空 checkpoint 目录 `/home/data/flink-checkpoints`，重新建 topic，
再按 CDC → DWD → DWS/ADS 的顺序提交。不要在旧 ODS topic 上直接重提 CDC，否则会追加第二份全量快照（坑 7）。

## 对账与验证

1. **DWD**：`dwd_order_detail` 有 **120,322** 行；`SUM(amount)` = **931,323,579.76**；90 个日期。
   与离线 DWD 的 paid 明细行数 120,322 一致。
2. **DWS**：`dws_daily_gmv` 的 120,322 条 changelog 更新合并后是 90 个 `dt` 键，逐日 GMV 合计 931,323,579.76。
3. **ADS**：print 输出的 changelog 形态是 `+I / -U / +U`；取每个 `dt` 最后一次 `+U/+I`，90 个日值求和
   = **931,323,579.76**。不要把中间更新行全部加总。
4. **源库复核**：在 MySQL 里执行 `verify.sql`，直接 join 源表同样得到 931,323,579.76；
   90 天逐日与 DWS 对比，最大绝对差 2.8e-08（浮点精度）。
5. **离线对账**：离线 DWD 重算 GMV = 931,323,579.76，与实时一分不差。
6. **MySQL 落地**：`rt_dw.dwd_order_detail` 120,322 行、`SUM(amount)` = 931,323,579.76；
   `rt_dw.ads_daily_gmv` 90 行、合计 931,323,579.76；DWD 按日与 ADS 逐日差异 0。
   Text2SQL 的实时数据源就直接读 `rt_dw.dwd_order_detail`（见 `ai/README.md`）。
7. **事件时间窗口**：`rt_dw.dws_daily_gmv_window` 90 个 `dt`、合计 931,323,579.76；
   与 `ads_daily_gmv` 逐日差异 0；`window_start/window_end` 是每天 00:00:00 到次日
   00:00:00（1 天滚动窗口）。回放 topic `dwd_order_event_replay` 共 120,323 条 =
   120,322 条 DWD 明细 + 1 条推进 watermark 的 0 元哨兵。
8. **BI 对账**：`docs/rt_dashboard.png` 读 `dw_ads.daily_gmv` 与 `rt_dw.ads_daily_gmv`，
   校验 90 天对齐、两边总额 931,323,579.76、最大日差 2.79e-08 元（容差 0.01 元）、
   超阈值天数 0；另有 `docs/rt_dashboard.csv` 可审计。
9. **实时维表 CDC**：`demo_db.ods_users` / `ods_products` / `ods_region` 经 Flink CDC 落到
   `rt_dw` 同名表；行数 20,000 / 200 / 6，逐行逐列差异 0，CRC32 内容指纹两侧相同；
   增量（update / insert / delete）验证通过并已还原。

`verify.sql` 的行数与 GMV 预期：

```
orders  100000
items   200008
paid_gmv 931323579.76
```

## 事件时间窗口（watermark 回放）

源表只有 `order_date`（日期），没有时分秒，直接拿 CDC 的乱序事件做 watermark 窗口会丢迟到数据。
这里做的是**回放验证**：把 120,322 条 DWD 明细按 `order_date` 排序写入 replay topic，以
`order_date` 作为事件时间做 1 天 TUMBLE，验证 watermark、窗口边界和结果正确性。

```bash
# 1) 建窗口结果表
docker exec -i mysql8 mysql -uroot -p123456 < stream/rt_window_ddl.sql

# 2) 生成按日期排序的回放文件（120,322 条 + 1 条 0 元哨兵）
~/sparkenv/bin/python stream/window_replay.py --out /tmp/dwd_window_replay.jsonl

# 3) 建 topic 并只生产一次（不要重复生产，否则窗口 GMV 会翻倍）
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic dwd_order_event_replay --partitions 1 --replication-factor 1
docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic dwd_order_event_replay < /tmp/dwd_window_replay.jsonl

# 4) 提交窗口作业
~/flink-1.20.6/bin/sql-client.sh -f stream/dws_daily_gmv_window.sql

# 5) 验证（应 90 天、931,323,579.76、与 ads_daily_gmv 差异 0）
docker exec -i mysql8 mysql -uroot -p123456 < stream/verify_window.sql
```

窗口边界在 `window_start` / `window_end`：`2026-01-01 00:00:00` 到 `2026-01-02 00:00:00`。
`2026-04-01` 的 0 元哨兵只负责把 3 月 31 日的窗口推关闭，窗口输出后过滤掉 4 月 1 日窗口。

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
但 200/200 行转换无误差；`ai/db.py` 的实时视图已改为从 `rt_dw.ods_*` 读取。

## 实时 BI 看板

```bash
# 读 dw_ads.daily_gmv 与 rt_dw.ads_daily_gmv；校验通过才会生成 PNG
~/sparkenv/bin/python stream/realtime_dashboard.py \
  --out docs/rt_dashboard.png --csv docs/rt_dashboard.csv
```

当前结果：90 天对齐；两边总额均 931,323,579.76；最大日差 2.79e-08 元；差异天数 0。
看板见 [docs/rt_dashboard.png](../docs/rt_dashboard.png)。

## 自动质量门

```bash
# 实时链路全量复核：源库 / DWD / ADS / 事件时间窗口 / 维表 CDC
~/sparkenv/bin/python scripts/realtime_quality_gate.py
```

当前实测 **29/29 PASS**，退出码 0。覆盖：

- 源库：orders 100,000、items 200,008、paid 明细 120,322、paid 订单 60,200、paid GMV 931,323,579.76、90 天
- DWD：行数 / 主键去重 / 订单数 / GMV / 日期数
- ADS：90 行 / 90 天 / GMV；DWD↔ADS 日期集合与逐日 GMV 差异
- 事件时间窗口：90 行 / 90 天 / GMV；窗口↔ADS 日期集合与逐日 GMV 差异
- 维表 CDC：20,000 / 200 / 6 行，源/目标内容指纹一致

退出码约定：0 通过；1 有校验失败；2 连接或查询出错。适合接到定时任务做质量门，输出日志即可。

## 踩过的坑

| # | 现象 | 根因 | 解法 |
|---|---|---|---|
| 1 | CDC 启动报 `SHOW MASTER STATUS` 语法错 | MySQL 8.4 移除了该语句（改为 `SHOW BINARY LOG STATUS`），当时 CDC 连接器还在发旧命令 | 降级到 MySQL 8.0 |
| 2 | `Public Key Retrieval is not allowed` | MySQL 8 默认 `caching_sha2_password`，连接器拉不到 RSA 公钥 | 建 `cdc@'%'` 并改成 `mysql_native_password` |
| 3 | timezone offset 校验失败 | MySQL 是 UTC，Flink 默认 Asia/Shanghai | CDC source 里加 `server-time-zone='UTC'` |
| 4 | 第二个作业一直 RESTARTING | 只有 1 个 slot | `config.yaml` 的 `numberOfTaskSlots` 改成 4，重启集群 |
| 5 | `ClassNotFoundException: KafkaSink` | jar 加了但没重启 / 旧 TaskManager 残留 | stop-cluster，清残留进程，再 start-cluster |
| 6 | join 报 state 超限（13.5MB > 5MB） | 默认 checkpoint 存在 JobManager 内存里 | `execution.checkpointing.storage = 'filesystem'` |
| 7 | 总 GMV 偏大 24 倍 | 取消重提 → 重新做全量快照 → topic 多份数据 | 删 topic，只重提一次 CDC，等快照完成后再跑 join |
| 8 | `flink cancel` 报 cannot parse JobID | 手打的 ID 少了位（31 vs 32） | 用 `grep -o '[0-9a-f]\{32\}'` 自动抓 |
| 9 | 分层时 upsert-kafka 源配 `scan.startup.mode` 报 Unsupported options | upsert-kafka 源固定从最早 offset 消费，不支持该配置 | 删掉该配置；重置时删 topic / 清 checkpoint |
| 10 | 事件时间窗口最后一天不输出 | 源数据最大事件时间到 03-31，watermark 不会超过最后窗口的结束时间 | 回放末尾追加 04-01 的 0 元哨兵推进 watermark；SQL 过滤掉 4 月 1 日窗口 |
| 11 | 手工 UPDATE 维表中文出现乱码 | docker 内 mysql 客户端默认连接字符集不是 utf8mb4，中文被按 latin1 写入，CDC 如实同步了乱码 | 运维 SQL 加 `--default-character-set=utf8mb4`；`load_dims.py` 和 JDBC sink 本身是 UTF-8 |

## 当前边界 / 下一步

- 当前 **DWD / DWS 已落 Kafka**，**DWD / ADS 已落 MySQL**（`rt_dw`），ADS 同时保留 print 便于对账。
- 主 `dws_ads_daily_gmv.sql` 的按日 `GROUP BY` 仍是**连续聚合**（适合快照回放）；另加了
  **事件时间窗口**作业 `dws_daily_gmv_window.sql`，用排序回放 + watermark 验证 TUMBLE，
  结果与连续聚合逐日一致。生产要接真实业务事件时间和迟到/乱序处理，当前源表只有日期。
- 实时维表 CDC 已落地到 `rt_dw`（`dim_cdc.sql` 一个作业三路）；离线源维表由
  `load_dims.py` 初始化，增删改靠 Flink CDC 持续同步。
- 实时 vs 离线的 BI 对账看板已生成；下一步可做交互式看板、真实事件时间接入、把维表 CDC
  接入 DWD 实时 join（当前 Text2SQL 使用 `rt_dw` 维表，DWD 作业本身未直接消费维表流）。
