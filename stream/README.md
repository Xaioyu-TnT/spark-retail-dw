# 实时链路（MySQL CDC → Kafka → Flink 分层 DWD / DWS / ADS）

在离线数仓之上补的一条实时链路：MySQL 8.0 的 `ods_orders` / `ods_order_items` 经 Flink CDC
读 binlog 写入 Kafka ODS；Flink SQL 再做 **DWD（明细）→ DWS（按日汇总）→ ADS（报表输出）**。

**实测结果**：DWD 120,322 行；DWS / ADS 最终 90 天 GMV 合计 **931,323,579.76**，与离线 DWD
重算结果完全一致。

## 结果（2026-12-17 实测）

| 层 | 介质 | 结果 |
|---|---|---|
| ODS | Kafka `ods_orders_cdc` / `ods_order_items_cdc` | 100,000 / 200,008 行 |
| DWD | Kafka `dwd_order_detail`（upsert-kafka，PK `order_id,item_id`） | 120,322 行；`SUM(amount)` = **931,323,579.76**；90 个日期 |
| DWD（MySQL） | `rt_dw.dwd_order_detail`（JDBC sink，upsert） | 120,322 行；`SUM(amount)` = **931,323,579.76** |
| DWS | Kafka `dws_daily_gmv`（upsert-kafka，PK `dt`） | 最终 90 个 `dt`；逐日 GMV 合计 **931,323,579.76** |
| ADS | print + `rt_dw.ads_daily_gmv`（JDBC sink） | 最终 90 个日值；合计 **931,323,579.76**；与 DWD 逐日差异 0 |
| 源库复核 | MySQL `verify.sql` | 90 天日 GMV 与 DWS 逐日一致；最大浮点差 2.8e-08 |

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

## 环境

- **Flink**：1.20.6（Java 17），standalone；`conf/config.yaml` 里 `numberOfTaskSlots: 4`
- **Flink connector jar**（放在 `~/flink-1.20.6/lib`）：
  - `flink-sql-connector-mysql-cdc-3.4.0.jar`
  - `mysql-connector-j-8.4.0.jar`
  - `flink-sql-connector-kafka-3.4.0-1.20.jar`
  - `flink-connector-jdbc-3.3.0-1.20.jar`（DWD/ADS 落 MySQL 用，Maven Central 可下）
- **MySQL 落地库**：`rt_dw`，表 `dwd_order_detail`、`ads_daily_gmv`；JDBC sink 用 `cdc` 用户
  - DWD/ADS 的 MySQL sink 是 upsert（表有主键），重跑最终值不变
- **MySQL**：8.0.46，数据库 `demo_db`，用户 `cdc@'%'` 使用 `mysql_native_password`（demo 密码 `123456`）
  - 注意：MySQL 8.4 移除了 `SHOW MASTER STATUS`，CDC 连接器会启动失败；本链路固定在 8.0
- **Kafka**：容器名 `kafka`，镜像 `apache/kafka:latest`，端口 `9092`
- **Checkpoint**：`stream/*.sql` 里使用 `file:///home/data/flink-checkpoints`
- **slot 数**：全链路 = 2 个 CDC + 1 个 DWD + 1 个 DWS/ADS = **4 个作业**，正好 4 个 slot；
  一步版老链路是 3 个作业。两个版本二选一，不要同时跑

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

`verify.sql` 的行数与 GMV 预期：

```
orders  100000
items   200008
paid_gmv 931323579.76
```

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

## 当前边界 / 下一步

- 当前 **DWD / DWS 已落 Kafka**，**DWD / ADS 已落 MySQL**（`rt_dw`），ADS 同时保留 print 便于对账。
- 按 `order_date` 的 `GROUP BY` 是**连续聚合**，不是事件时间窗口；当前是快照回放场景，结果会收敛到离线值。
  真实在线流需要补 watermark / 窗口、乱序与迟到处理。
- 下一步：接看板 / BI；事件时间窗口；Text2SQL 已经能读实时源，后续可把实时明细再扩更多维度。
