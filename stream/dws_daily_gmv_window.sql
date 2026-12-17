-- 事件时间窗口：读取按 order_date 排序回放的 DWD 事件，1 天滚动窗口 + watermark
-- 说明：当前 MySQL 源表只有 order_date（没有时分秒），所以用 order_date 作为事件时间，
--       并先把历史明细按日期排序写入 replay topic，验证 watermark 窗口语义；
--       真实在线流应把 event_time 换成业务事件时间，并按实时顺序到达。
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE event_src (
  order_id INT,
  item_id INT,
  order_date STRING,
  amount DOUBLE,
  ts AS TO_TIMESTAMP(order_date),
  WATERMARK FOR ts AS ts - INTERVAL '0' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'dwd_order_event_replay',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'dws_window_replay',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false'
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
