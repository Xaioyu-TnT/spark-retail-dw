-- DWS/ADS 层：读 DWD 的 upsert-kafka，按日汇总 GMV
--   DWS：写入 Kafka dws_daily_gmv（upsert-kafka，按 dt 更新）
--   ADS：同一份日 GMV print + 写 MySQL rt_dw.ads_daily_gmv（JDBC upsert）
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE dwd_src (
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
  'properties.group.id' = 'dws_ads_daily_gmv',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE dws_sink (
  dt STRING,
  gmv DOUBLE,
  PRIMARY KEY (dt) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dws_daily_gmv',
  'properties.bootstrap.servers' = 'localhost:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE ads_sink (
  dt STRING,
  gmv DOUBLE
) WITH ('connector' = 'print');

CREATE TABLE ads_mysql_sink (
  dt DATE,
  gmv DOUBLE,
  PRIMARY KEY (dt) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'ads_daily_gmv',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

CREATE TEMPORARY VIEW dws_daily AS
SELECT order_date AS dt,
       SUM(amount) AS gmv
FROM dwd_src
WHERE order_id > 0
GROUP BY order_date;

BEGIN STATEMENT SET;
INSERT INTO dws_sink SELECT dt, gmv FROM dws_daily;
INSERT INTO ads_sink SELECT dt, gmv FROM dws_daily;
INSERT INTO ads_mysql_sink SELECT CAST(dt AS DATE), gmv FROM dws_daily;
END;
