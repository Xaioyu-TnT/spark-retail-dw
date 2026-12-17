-- 实时维表 CDC 的建表脚本：源库 demo_db 三张维表 + 目标库 rt_dw 三张维表
-- 数据来源：离线数仓 parquet（ods_users 20,000 / ods_products 200 / ods_region 6）
-- 链路：离线 parquet --load_dims.py--> demo_db（binlog 源）--dim_cdc.sql(Flink CDC)--> rt_dw（JDBC sink）
--
-- 设计要点：
--   1. demo_db 与 rt_dw 的同名维表列、类型、主键完全一致，CDC 只做搬运不做转换；
--   2. 主键 user_id / product_id / region_id：Flink CDC 据此产出 upsert 流，JDBC sink 据此 upsert；
--   3. price 用 DECIMAL(10,2)：离线 parquet 的 price 为 DOUBLE 且全部只有两位小数
--      （65.55 ~ 7947.50，已核对 200/200 行 CAST 无误差），金额用定点数避免浮点误差；
--      load_dims.py 灌数时统一 CAST(price AS DECIMAL(10,2))；
--   4. gender 用 CHAR(1)（M/F），名称/品类用带长度上限的 VARCHAR，日期用 DATE，年龄用 INT；
--   5. 不建外键：维表全量灌数不受加载顺序限制，也避免 CDC / JDBC 写入时的外键检查开销；
--      region_id / category 建普通索引，方便后续 Text2SQL 关联与分组；
--   6. 全部 CREATE ... IF NOT EXISTS，可重复执行；load_dims.py 会逐条执行本文件（按 ; 切分）。
--
-- 执行方式（任选其一）：
--   docker exec -i mysql8 mysql -uroot -p123456 < stream/rt_dims_ddl.sql
--   ~/projects/text2sql/.venv/bin/python stream/load_dims.py   （自动执行本文件）

CREATE DATABASE IF NOT EXISTS demo_db DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE DATABASE IF NOT EXISTS rt_dw   DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;

-- ============================================================================
-- 源库 demo_db：Flink CDC 的 binlog 来源，由 load_dims.py 从离线 parquet 灌入
-- ============================================================================

CREATE TABLE IF NOT EXISTS demo_db.ods_users (
  user_id    INT         NOT NULL COMMENT '用户ID，主键',
  user_name  VARCHAR(32) NOT NULL COMMENT '用户名（离线最大 10 字符）',
  gender     CHAR(1)     NOT NULL COMMENT '性别：M/F',
  age        INT         NOT NULL COMMENT '年龄（离线范围 18~60）',
  region_id  INT         NOT NULL COMMENT '地区ID，关联 ods_region.region_id',
  reg_date   DATE        NOT NULL COMMENT '注册日期（2025-01-01 ~ 2026-01-01）',
  PRIMARY KEY (user_id),
  KEY idx_users_region (region_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='用户维表（实时 CDC 源）';

CREATE TABLE IF NOT EXISTS demo_db.ods_products (
  product_id    INT           NOT NULL COMMENT '商品ID，主键',
  product_name  VARCHAR(64)   NOT NULL COMMENT '商品名（离线最大 11 字符）',
  category      VARCHAR(16)   NOT NULL COMMENT '品类：服饰/手机/电脑/图书/家电/食品 共 6 类',
  price         DECIMAL(10,2) NOT NULL COMMENT '单价（离线 DOUBLE 均为两位小数，65.55~7947.50）',
  PRIMARY KEY (product_id),
  KEY idx_products_category (category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='商品维表（实时 CDC 源）';

CREATE TABLE IF NOT EXISTS demo_db.ods_region (
  region_id    INT         NOT NULL COMMENT '地区ID，主键',
  region_name  VARCHAR(16) NOT NULL COMMENT '地区名：华东/华北/华南/华中/西南/东北',
  PRIMARY KEY (region_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='地区维表（实时 CDC 源）';

-- ============================================================================
-- 目标库 rt_dw：Flink CDC + JDBC sink 落库结果，供实时数仓 / Text2SQL 查询
-- 列、类型、主键与 demo_db 侧一一对应
-- ============================================================================

CREATE TABLE IF NOT EXISTS rt_dw.ods_users (
  user_id    INT         NOT NULL COMMENT '用户ID，主键',
  user_name  VARCHAR(32) NOT NULL COMMENT '用户名',
  gender     CHAR(1)     NOT NULL COMMENT '性别：M/F',
  age        INT         NOT NULL COMMENT '年龄',
  region_id  INT         NOT NULL COMMENT '地区ID',
  reg_date   DATE        NOT NULL COMMENT '注册日期',
  PRIMARY KEY (user_id),
  KEY idx_users_region (region_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='用户维表（Flink CDC 实时同步）';

CREATE TABLE IF NOT EXISTS rt_dw.ods_products (
  product_id    INT           NOT NULL COMMENT '商品ID，主键',
  product_name  VARCHAR(64)   NOT NULL COMMENT '商品名',
  category      VARCHAR(16)   NOT NULL COMMENT '品类',
  price         DECIMAL(10,2) NOT NULL COMMENT '单价',
  PRIMARY KEY (product_id),
  KEY idx_products_category (category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='商品维表（Flink CDC 实时同步）';

CREATE TABLE IF NOT EXISTS rt_dw.ods_region (
  region_id    INT         NOT NULL COMMENT '地区ID，主键',
  region_name  VARCHAR(16) NOT NULL COMMENT '地区名',
  PRIMARY KEY (region_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='地区维表（Flink CDC 实时同步）';
