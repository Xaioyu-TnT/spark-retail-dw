-- 实时维表 CDC：demo_db 三张维表（binlog）→ Flink CDC
--   → rt_dw 三张维表（JDBC upsert，供 AI/BI 查询与维表复核）
--   → Kafka 三张维表 topic（upsert-kafka，供 DWD 流式维表 join 直接消费）
--
-- 一条 statement set = 一个 Flink 作业（3 条 source → 2 个 sink 管道）：
--   demo_db.ods_users      → rt_dw.ods_users + dim_users_cdc      （PK user_id）
--   demo_db.ods_products   → rt_dw.ods_products + dim_products_cdc（PK product_id）
--   demo_db.ods_region     → rt_dw.ods_region + dim_region_cdc    （PK region_id）
--
-- 前置步骤：
--   1) 建源表 + 目标表：rt_dims_ddl.sql（load_dims.py 会自动执行）
--   2) 灌数：~/projects/text2sql/.venv/bin/python stream/load_dims.py
--      预期 demo_db 行数 20,000 / 200 / 6
--   3) 提交本作业（在仓库根目录）：
--        ~/flink-1.20.6/bin/sql-client.sh -f stream/dim_cdc.sql
--      注意：sql-client 可能退出码 1，但作业已提交；用 `~/flink-1.20.6/bin/flink list` 确认 RUNNING
--   4) 复核：docker exec -i mysql8 mysql -uroot -p123456 < stream/verify_dims.sql
--
-- 设计说明：
--   * 源端用 mysql-cdc，默认 scan.startup.mode=initial：先做全量快照（20,000 / 200 / 6），
--     再持续追 binlog，所以“建表灌数后再起 CDC”能一次拿全量 + 后续增量。
--   * 三张表都有主键：CDC 产出 +I / +U / -D changelog，sink 声明 PRIMARY KEY 后 JDBC 走
--     upsert（INSERT ... ON DUPLICATE KEY UPDATE / DELETE），增量改一行只影响一行。
--   * 列类型与 MySQL 源表一一对应：INT / STRING（CHAR、VARCHAR）/ DATE / DECIMAL(10,2)。
--     注意：MySQL 的 CHAR(1)、VARCHAR(n) 在 Flink CDC 里统一映射为 STRING。
--   * server-id 显式用 7101~7103：多个 CDC source 必须使用不同的 MySQL 复制 client id；
--     连接器默认在 5400~6400 随机取，三路同作业或和别人作业撞 id 会报 “server id already in use”。
--   * checkpoint 5s：MySQL CDC 的 binlog 位点保存在 checkpoint 里；开启后作业重启可从位点续追，
--     不会重做全量快照。JDBC sink 按主键 upsert，重放是幂等的。
--   * 三路分开建表：某一类维表出问题便于单独观察 / 恢复，不互相阻塞。
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'pipeline.name' = 'rt_dims_cdc';

-- ============================================================================
-- 源端：demo_db 三张维表（MySQL CDC，读取全量快照 + binlog 增量）
-- ============================================================================
CREATE TABLE users_cdc (
  user_id    INT,
  user_name  STRING,
  gender     STRING,
  age        INT,
  region_id  INT,
  reg_date   DATE,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'localhost',
  'port' = '3306',
  'username' = 'cdc',
  'password' = '123456',
  'database-name' = 'demo_db',
  'table-name' = 'ods_users',
  'server-time-zone' = 'UTC',
  'server-id' = '7101',
  'scan.startup.mode' = 'initial'
);

CREATE TABLE products_cdc (
  product_id    INT,
  product_name  STRING,
  category      STRING,
  price         DECIMAL(10, 2),
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'localhost',
  'port' = '3306',
  'username' = 'cdc',
  'password' = '123456',
  'database-name' = 'demo_db',
  'table-name' = 'ods_products',
  'server-time-zone' = 'UTC',
  'server-id' = '7102',
  'scan.startup.mode' = 'initial'
);

CREATE TABLE region_cdc (
  region_id    INT,
  region_name  STRING,
  PRIMARY KEY (region_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'localhost',
  'port' = '3306',
  'username' = 'cdc',
  'password' = '123456',
  'database-name' = 'demo_db',
  'table-name' = 'ods_region',
  'server-time-zone' = 'UTC',
  'server-id' = '7103',
  'scan.startup.mode' = 'initial'
);

-- ============================================================================
-- 目标端：rt_dw 三张维表（JDBC sink；声明主键 → upsert / delete）
-- ============================================================================
CREATE TABLE users_sink (
  user_id    INT,
  user_name  STRING,
  gender     STRING,
  age        INT,
  region_id  INT,
  reg_date   DATE,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ods_users',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

CREATE TABLE products_sink (
  product_id    INT,
  product_name  STRING,
  category      STRING,
  price         DECIMAL(10, 2),
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ods_products',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

CREATE TABLE region_sink (
  region_id    INT,
  region_name  STRING,
  PRIMARY KEY (region_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ods_region',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

-- Kafka 维表 topic：DWD 直接作为流式维表源（upsert-kafka，PK 与维表一致）
CREATE TABLE users_kafka_sink (
  user_id    INT,
  user_name  STRING,
  gender     STRING,
  age        INT,
  region_id  INT,
  reg_date   DATE,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dim_users_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE products_kafka_sink (
  product_id    INT,
  product_name  STRING,
  category      STRING,
  price         DECIMAL(10, 2),
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dim_products_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE region_kafka_sink (
  region_id    INT,
  region_name  STRING,
  PRIMARY KEY (region_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dim_region_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

-- ============================================================================
-- 一个作业跑三路：statement set 保证六条管道在同一个 JobGraph 里提交
-- ============================================================================
BEGIN STATEMENT SET;

INSERT INTO users_sink
SELECT user_id, user_name, gender, age, region_id, reg_date
FROM users_cdc;

INSERT INTO products_sink
SELECT product_id, product_name, category, price
FROM products_cdc;

INSERT INTO region_sink
SELECT region_id, region_name
FROM region_cdc;

INSERT INTO users_kafka_sink
SELECT user_id, user_name, gender, age, region_id, reg_date
FROM users_cdc;

INSERT INTO products_kafka_sink
SELECT product_id, product_name, category, price
FROM products_cdc;

INSERT INTO region_kafka_sink
SELECT region_id, region_name
FROM region_cdc;

END;
