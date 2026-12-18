-- 真实事件时间窗口：直接读取 DWD upsert topic（event_time 来自源表 demo_db.ods_orders.event_time）
--   DWD 不再按日期排序回放；历史 90 天快照由 CDC 按主键顺序写入，事件时间到达顺序是乱的，
--   所以 bootstrap 用 95 天 watermark delay，末尾再用 0 元哨兵推进 watermark 收卷。
--   真实线上增量流应把 95 DAY 调小到分钟级；本 SQL 是历史快照 bootstrap 专用版本。
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE event_src (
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
  ts AS TO_TIMESTAMP(event_time),
  WATERMARK FOR ts AS ts - INTERVAL '95' DAY,
  PRIMARY KEY (order_id, item_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dwd_order_detail',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'dws_event_time_window',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE window_mysql_sink (
  dt DATE,
  window_start STRING,
  window_end STRING,
  gmv DOUBLE,
  PRIMARY KEY (dt) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'dws_daily_gmv_window',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

CREATE TEMPORARY VIEW window_daily AS
SELECT CAST(window_start AS DATE) AS dt,
       CAST(window_start AS STRING) AS window_start,
       CAST(window_end AS STRING) AS window_end,
       SUM(amount) AS gmv
FROM TABLE(TUMBLE(TABLE event_src, DESCRIPTOR(ts), INTERVAL '1' DAY))
GROUP BY window_start, window_end;

INSERT INTO window_mysql_sink
SELECT dt, window_start, window_end, gmv
FROM window_daily
WHERE dt < DATE '2026-04-01';
