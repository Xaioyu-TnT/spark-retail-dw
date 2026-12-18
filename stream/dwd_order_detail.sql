-- DWD 层：读取 ODS 两个 CDC topic，join 订单 + 明细，只保留 paid
-- 维度：通过 JDBC lookup join 直接读取 CDC 同步后的 rt_dw.ods_users / ods_products / ods_region
--       （维表 CDC 作业先运行；DWD 不再依赖 AI 层临时 join 维表）
-- 事件时间：orders.event_time 进入 DWD，并随 DWD upsert topic 下发给事件时间窗口作业
-- 两路 sink：Kafka upsert dwd_order_detail + MySQL rt_dw.dwd_order_detail
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'execution.runtime-mode' = 'streaming';
SET 'table.local-time-zone' = 'Asia/Shanghai';

CREATE TABLE orders_src (
  order_id INT,
  user_id INT,
  order_date DATE,
  event_time TIMESTAMP(3),
  order_status STRING,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_orders_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'dwd_orders',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json'
);

CREATE TABLE items_src (
  item_id INT,
  order_id INT,
  product_id INT,
  quantity INT,
  unit_price DOUBLE,
  PRIMARY KEY (item_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_order_items_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'dwd_items',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json'
);

-- 维表：CDC 作业已把 demo_db 三维表同步到 rt_dw.ods_*；DWD 用 lookup join 直接读取
CREATE TABLE dim_users (
  user_id INT,
  user_name STRING,
  gender STRING,
  age INT,
  region_id INT,
  reg_date DATE,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ods_users',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver',
  'lookup.cache.max-rows' = '20000',
  'lookup.cache.ttl' = '10 min'
);

CREATE TABLE dim_products (
  product_id INT,
  product_name STRING,
  category STRING,
  price DECIMAL(10, 2),
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ods_products',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver',
  'lookup.cache.max-rows' = '200',
  'lookup.cache.ttl' = '10 min'
);

CREATE TABLE dim_region (
  region_id INT,
  region_name STRING,
  PRIMARY KEY (region_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ods_region',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver',
  'lookup.cache.max-rows' = '6',
  'lookup.cache.ttl' = '10 min'
);

CREATE TABLE dwd_sink (
  order_id INT,
  item_id INT,
  user_id INT,
  product_id INT,
  category STRING,
  region_name STRING,
  order_status STRING,
  quantity INT,
  unit_price DOUBLE,
  amount DOUBLE,
  age_group STRING,
  order_date STRING,
  event_time STRING,
  PRIMARY KEY (order_id, item_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dwd_order_detail',
  'properties.bootstrap.servers' = 'localhost:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE dwd_mysql_sink (
  order_id INT,
  item_id INT,
  user_id INT,
  product_id INT,
  category STRING,
  region_name STRING,
  order_status STRING,
  quantity INT,
  unit_price DOUBLE,
  amount DECIMAL(12, 2),
  age_group STRING,
  order_date DATE,
  event_time TIMESTAMP(3),
  PRIMARY KEY (order_id, item_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=Asia/Shanghai&characterEncoding=UTF-8',
  'table-name' = 'dwd_order_detail',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

CREATE TEMPORARY VIEW base AS
SELECT o.order_id,
       i.item_id,
       o.user_id,
       i.product_id,
       o.order_date,
       CAST(o.event_time AS STRING) AS event_time,
       i.quantity,
       i.unit_price,
       i.quantity * i.unit_price AS amount,
       PROCTIME() AS proc_time
FROM orders_src o
JOIN items_src i ON o.order_id = i.order_id
WHERE o.order_status = 'paid';

CREATE TEMPORARY VIEW dwd_detail AS
SELECT b.order_id,
       b.item_id,
       b.user_id,
       b.product_id,
       p.category,
       r.region_name,
       'paid' AS order_status,
       b.quantity,
       b.unit_price,
       b.amount,
       CASE WHEN u.age < 26 THEN '18-25'
            WHEN u.age < 36 THEN '26-35'
            WHEN u.age < 46 THEN '36-45'
            ELSE '46+' END AS age_group,
       b.order_date,
       b.event_time
FROM base b
JOIN dim_users FOR SYSTEM_TIME AS OF b.proc_time u ON b.user_id = u.user_id
JOIN dim_products FOR SYSTEM_TIME AS OF b.proc_time p ON b.product_id = p.product_id
JOIN dim_region FOR SYSTEM_TIME AS OF b.proc_time r ON u.region_id = r.region_id;

BEGIN STATEMENT SET;
INSERT INTO dwd_sink
SELECT order_id, item_id, user_id, product_id,
       category, region_name, order_status, quantity, unit_price, amount,
       age_group, CAST(order_date AS STRING), event_time
FROM dwd_detail;
INSERT INTO dwd_mysql_sink
SELECT order_id, item_id, user_id, product_id,
       category, region_name, order_status, quantity, unit_price,
       CAST(amount AS DECIMAL(12, 2)), age_group, order_date,
       CAST(event_time AS TIMESTAMP(3))
FROM dwd_detail;
END;
