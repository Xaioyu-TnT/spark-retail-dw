# -*- coding: utf-8 -*-
"""Hive 实操 1：内部表 vs 外部表（D6，八步）

和 hive/hive_ddl.py 的区别：那支只做了外部表，这支补上内部表做对照，
重点只有一个 —— DROP 之后数据还在不在。

跑法：
    cd ~/bigdata && source ~/sparkenv/bin/activate
    python hive/hive_inner_vs_ext.py

每一步都会打印「实际看到什么」，八步都过了一遍再看输出对不对。
"""
import os
import shutil
from urllib.parse import urlparse
from pyspark.sql import SparkSession

BASE = "/home/data/bigdata/jobs"
LOC = f"{BASE}/warehouse_v2/dwd_order_detail"      # 已有的 parquet 目录（外部表指向它）
META = f"{BASE}/hive_meta"
DAY = "2026-01-15"

if not os.path.exists(LOC):
    raise SystemExit(f"[停] 找不到 {LOC} —— 先确认 warehouse_v2/dwd_order_detail 存在")

# Derby 只允许单连接，重跑前先清元数据（和 hive_ddl.py 一样的处理）
if os.path.exists(META):
    shutil.rmtree(META, ignore_errors=True)

# 注意那条 javax.jdo 配置：Spark 3 只认 spark. 前缀，这一行会被静默忽略
# （启动日志里有 "Ignoring non-Spark config property" 的 Warning），元数据库实际落在
# 当前目录的 metastore_db。留着是为了兼容老写法，删掉不影响实验结果。
spark = (SparkSession.builder
         .appName("hive_inner_vs_ext")
         .config("spark.sql.warehouse.dir", f"{BASE}/hive_warehouse")
         .config("spark.sql.catalogImplementation", "hive")
         .config("javax.jdo.option.ConnectionURL",
                 f"jdbc:derby:;databaseName={META}/metastore_db;create=true")
         .enableHiveSupport()
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def run(sql, title):
    print(f"\n--- {title} ---")
    print("SQL>", " ".join(sql.split())[:140])
    df = spark.sql(sql)
    if df.columns:
        df.show(12, truncate=False)
    return df


def table_type(name):
    rows = spark.sql(f"DESCRIBE FORMATTED {name}").collect()
    out = {}
    for r in rows:
        k = r["col_name"].strip() if r["col_name"] else ""
        if k in ("Type", "Location", "Table Type"):
            out[k] = (r["data_type"] or "").strip()
    return out


def to_local(path):
    """Hive 给的 Location 是 URI（file:/home/...），os 系列函数要的是本地路径"""
    path = (path or "").strip()
    if path.startswith("file:"):
        return urlparse(path).path
    return path


def dir_stat(path):
    path = to_local(path)
    if not os.path.isdir(path):
        return f"目录不存在（查的是 {path}）"
    files = sum(len(f) for _, _, f in os.walk(path))
    return f"目录存在，{files} 个文件"


COLS = ("order_id, item_id, user_id, product_id, category, region_name, "
        "order_status, quantity, unit_price, amount, age_group")

print("=" * 76)
print("Hive 实操 1：内部表 vs 外部表")
print("=" * 76)

# ---------- 第 1 步：建内部表 ----------
spark.sql("DROP TABLE IF EXISTS t_inner")
spark.sql(f"""
CREATE TABLE t_inner (
    order_id     INT,
    item_id      INT,
    user_id      INT,
    product_id   INT,
    category     STRING,
    region_name  STRING,
    order_status STRING,
    quantity     INT,
    unit_price   DOUBLE,
    amount       DECIMAL(12,2),
    age_group    STRING
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
""")
info_inner = table_type("t_inner")
print(f"\n[1] 内部表建好：Table Type = {info_inner.get('Type', '?')}，Location = {info_inner.get('Location', '?')}")

# ---------- 第 2 步：建外部表 ----------
spark.sql("DROP TABLE IF EXISTS t_ext")
spark.sql(f"""
CREATE EXTERNAL TABLE t_ext (
    order_id     INT,
    item_id      INT,
    user_id      INT,
    product_id   INT,
    category     STRING,
    region_name  STRING,
    order_status STRING,
    quantity     INT,
    unit_price   DOUBLE,
    amount       DECIMAL(12,2),
    age_group    STRING
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '{LOC}'
""")
info_ext = table_type("t_ext")
print(f"[2] 外部表建好：Table Type = {info_ext.get('Type', '?')}，Location = {info_ext.get('Location', '?')}")

# ---------- 第 3 步：外部表的分区是空的 ----------
n_part = spark.sql("SHOW PARTITIONS t_ext").count()
print(f"[3] MSCK 之前 t_ext 的分区数 = {n_part}（预期 0）")

# ---------- 第 4 步：登记分区 ----------
spark.sql("MSCK REPAIR TABLE t_ext")
n_part2 = spark.sql("SHOW PARTITIONS t_ext").count()
print(f"[4] MSCK REPAIR 之后分区数 = {n_part2}（预期 90）")

# ---------- 第 5 步：往内部表插一天数据 ----------
spark.sql(f"""
INSERT INTO t_inner PARTITION (order_date = '{DAY}')
SELECT {COLS} FROM t_ext WHERE order_date = '{DAY}'
""")
inner_loc = info_inner.get("Location", "")
print(f"[5] 插入完成，内部表目录：{dir_stat(inner_loc)}")

# ---------- 第 6 步：两表行数 ----------
total_ext = spark.sql("SELECT COUNT(*) AS c FROM t_ext").collect()[0]["c"]
one_ext = spark.sql(f"SELECT COUNT(*) AS c FROM t_ext WHERE order_date='{DAY}'").collect()[0]["c"]
one_inner = spark.sql("SELECT COUNT(*) AS c FROM t_inner").collect()[0]["c"]
print(f"[6] t_ext 全表 {total_ext:,} 行；{DAY} 分区 {one_ext:,} 行；t_inner {one_inner:,} 行")
assert one_ext == one_inner, "内部表和外部表同一天行数不一致，说明插入有问题"

# ---------- 第 7 步：DROP 内部表 ----------
print(f"[7] DROP t_inner 之前：{dir_stat(inner_loc)}")
spark.sql("DROP TABLE t_inner")
print(f"[7] DROP t_inner 之后：{dir_stat(inner_loc)}   ← 内部表删表 = 删数据")

# ---------- 第 8 步：DROP 外部表 ----------
print(f"[8] DROP t_ext 之前：{dir_stat(LOC)}")
spark.sql("DROP TABLE t_ext")
print(f"[8] DROP t_ext 之后：{dir_stat(LOC)}   ← 外部表只删元数据，数据还在")

spark.stop()

print("\n" + "=" * 76)
print("结论三句（抄到纸上）：")
print("  1. 内部表由 Hive 管生命周期，DROP 连数据一起删")
print("  2. 外部表只删元数据，数据留在 HDFS / 本地目录上")
print("  3. ODS 层接外部数据源用 EXTERNAL TABLE + LOCATION，DWD 之后自己产出的用内部表")
print("=" * 76)
