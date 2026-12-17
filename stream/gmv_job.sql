-- 一步版老链路（保留对照；不要和分层版 dwd_order_detail.sql + dws_ads_daily_gmv.sql 同时跑）
-- 两条 Kafka CDC 流 join，过滤 paid，按 order_date 聚合日 GMV；print 输出
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE orders_src (
  order_id INT,
  user_id INT,
  order_date DATE,
  order_status STRING,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_orders_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'gmv_orders',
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
  'properties.group.id' = 'gmv_items',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json'
);

CREATE TABLE gmv_sink (
  dt STRING,
  gmv DOUBLE
) WITH ('connector' = 'print');

INSERT INTO gmv_sink
SELECT CAST(o.order_date AS STRING) AS dt,
       SUM(i.quantity * i.unit_price) AS gmv
FROM orders_src o
JOIN items_src i ON o.order_id = i.order_id
WHERE o.order_status = 'paid'
GROUP BY o.order_date;
