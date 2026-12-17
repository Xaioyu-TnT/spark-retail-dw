# 实时链路（MySQL CDC → Kafka → Flink）

在离线数仓之上补的一条实时链路：MySQL 8.0 的 `ods_orders` / `ods_order_items`
经 Flink CDC 读 binlog 写入 Kafka，再由 Flink SQL 双流 join、过滤 `paid`、按 `order_date`
聚合日 GMV。

**实测结果**：90 天 GMV 合计 **931,323,579.76**，与离线 DWD 重算结果完全一致。

## 结果

| 项 | 值 |
|---|---|
| 源表 | `demo_db.ods_orders` **100,000** 行；`demo_db.ods_order_items` **200,008** 行 |
| Kafka | `ods_orders_cdc` / `ods_order_items_cdc` |
| 计算 | join on `order_id`，`order_status='paid'`，`SUM(quantity * unit_price)`，按 `order_date` 聚合 |
| 对账 | 90 天（2026-01-01 ~ 2026-03-31）合计 **931,323,579.76**，与离线 DWD 一致 |

一个数字同时验证了四件事：没有丢数、没有重复、join 口径正确、聚合口径正确。

## 架构

```
MySQL 8.0（demo_db）
  ods_orders 100,000 行 / ods_order_items 200,008 行
        │  Flink CDC 3.4.0（mysql-cdc，读 binlog）
        ▼
Kafka（apache/kafka:latest，localhost:9092）
  ods_orders_cdc / ods_order_items_cdc
        │  Flink SQL（debezium-json，双流 join）
        │  WHERE order_status='paid'，GROUP BY order_date
        ▼
日 GMV（print）
        │  流批对账
离线 Spark DWD 重算：931,323,579.76  ←  一致
```

## 文件

| 文件 | 作用 |
|---|---|
| `cdc_kafka.sql` | MySQL `ods_orders` → Kafka `ods_orders_cdc` |
| `cdc_order_items.sql` | MySQL `ods_order_items` → Kafka `ods_order_items_cdc` |
| `gmv_job.sql` | 两个 Kafka source 双流 join → 按日 GMV → print |
| `cdc_test.sql` | 连通性冒烟测试：只读 `ods_orders` 直接 print，不经过 Kafka，用于排障 |
| `mysql_ddl.sql` | 源库两张表的 DDL（与 VM 上实际 MySQL 表一致） |
| `verify.sql` | 源库侧的 90 天 GMV / 行数复核 SQL |

## 环境

- **Flink**：1.20.6（Java 17），standalone；`conf/config.yaml` 里 `numberOfTaskSlots: 4`
- **Flink connector jar**（放在 `~/flink-1.20.6/lib`）：
  - `flink-sql-connector-mysql-cdc-3.4.0.jar`
  - `mysql-connector-j-8.4.0.jar`
  - `flink-sql-connector-kafka-3.4.0-1.20.jar`
- **MySQL**：8.0.46，数据库 `demo_db`，用户 `cdc@'%'` 使用 `mysql_native_password`（demo 密码 `123456`）
  - 注意：MySQL 8.4 移除了 `SHOW MASTER STATUS`，CDC 连接器会启动失败；本链路固定在 8.0
- **Kafka**：容器名 `kafka`，镜像 `apache/kafka:latest`，端口 `9092`
- **Checkpoint**：`gmv_job.sql` 里使用 `file:///home/data/flink-checkpoints`
- 源表数据来自 `jobs/gen_data.py` 生成的订单/明细，导入 MySQL 后行数应为 100,000 / 200,008

## 跑起来

```bash
# 0) 如果还没有 Kafka（已有容器可跳过）
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_HEAP_OPTS="-Xmx512m -Xms512m" apache/kafka:latest

# 1) 建 topic（已存在会跳过）
for t in ods_orders_cdc ods_order_items_cdc; do
  docker exec -i kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done

# 2) 起 Flink（standalone）
~/flink-1.20.6/bin/start-cluster.sh
jps    # 应看到 JobManager（StandaloneSessionClusterEntrypoint）+ TaskManager

# 3) 在仓库根目录提交三个作业（在 VM 上也可以把 SQL 放在 ~/ 下）
cd ~/spark-retail-dw
~/flink-1.20.6/bin/sql-client.sh -f stream/cdc_kafka.sql
~/flink-1.20.6/bin/sql-client.sh -f stream/cdc_order_items.sql
# 等两个 CDC 作业完成快照、数据进入 Kafka 后，再提交 join
~/flink-1.20.6/bin/sql-client.sh -f stream/gmv_job.sql

# 4) 看 print 输出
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

## 对账

1. **实时侧**：`gmv_job.sql` 的 print 是 changelog 输出；取每个 `dt` 的最终值，90 天求和 = **931,323,579.76**。
2. **源库侧**：在 MySQL 里执行 `verify.sql`，直接 join 源表得到同一个数。
3. **离线侧**：离线 DWD 重算 GMV = **931,323,579.76**。

注意不要把 print 里的中间更新行全部加总——同一个日期会先后出现多次更新，取最终值再汇总。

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

## 当前边界 / 下一步

- 目前是**实时链路 MVP**：`gmv_job.sql` 在一步里完成 join + 聚合，还没有拆成 DWD / DWS / ADS 分层；
  sink 是 print，没有落 MySQL / BI。
- 按 `order_date` 的 `GROUP BY` 是**连续聚合**，不是事件时间窗口；当前是快照回放场景，结果会收敛到离线值。
  真实在线流需要补 watermark / 窗口、乱序与迟到处理。
- 下一步：DWD（join + 过滤）→ DWS（日/维度汇总）→ ADS（MySQL sink），再给 `ai/` 的 Text2SQL 接实时数据源。
