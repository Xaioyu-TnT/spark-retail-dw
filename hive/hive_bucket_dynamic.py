# -*- coding: utf-8 -*-
"""Hive 实操 2+3：分桶表 & 动态分区（明天下午照这个跑）

实操 2：按 user_id 分 8 桶，验证桶文件数、和分区表对比
实操 3：动态分区插入，只覆盖本次涉及的日期分区 + EXPLAIN 看分区裁剪

跑法：
    cd ~/bigdata && source ~/sparkenv/bin/activate
    python hive/hive_bucket_dynamic.py

两个坑提前说明：
1. 分桶表写不进去：多半是 Spark 对 Hive SerDe 表写桶需要开 spark.sql.sources.bucketing.enabled，
   脚本已经显式设置；仍然失败会打印提示而不是中断。
2. 动态分区默认严格模式（要求至少一个静态分区），脚本开了 nonstrict。
"""
import os
import shutil

from pyspark.sql import SparkSession

BASE = "/home/data/bigdata/jobs"
LOC = f"{BASE}/warehouse_v2/dwd_order_detail"
META = f"{BASE}/hive_meta"
DAY = "2026-01-15"

if not os.path.exists(LOC):
    raise SystemExit(f"[停] 找不到 {LOC}")

if os.path.exists(META):
    shutil.rmtree(META, ignore_errors=True)
for _t in ("dwd_bucket", "dwd_dyn", "t_ext2"):
    _d = f"{BASE}/hive_warehouse/{_t}"
    if os.path.isdir(_d):
        shutil.rmtree(_d, ignore_errors=True)

spark = (SparkSession.builder
         .appName("hive_bucket_dynamic")
         .config("spark.sql.warehouse.dir", f"{BASE}/hive_warehouse")
         .config("spark.sql.catalogImplementation", "hive")
         .config("spark.sql.sources.bucketing.enabled", "true")
         .enableHiveSupport()
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

spark.sql("SET hive.exec.dynamic.partition=true")
spark.sql("SET hive.exec.dynamic.partition.mode=nonstrict")

COLS = ("order_id, item_id, user_id, product_id, category, region_name, "
        "order_status, quantity, unit_price, amount, age_group")


def num(sql):
    return spark.sql(sql).collect()[0][0]


print("=" * 76)
print("实操 2：分桶表（按 user_id 分 8 桶）")
print("=" * 76)

# 先建外部表指向已有目录，当数据源
spark.sql("DROP TABLE IF EXISTS t_ext2")
spark.sql(f"""
CREATE EXTERNAL TABLE t_ext2 (
    order_id INT, item_id INT, user_id INT, product_id INT, category STRING,
    region_name STRING, order_status STRING, quantity INT, unit_price DOUBLE,
    amount DECIMAL(12,2), age_group STRING
) PARTITIONED BY (order_date STRING) STORED AS PARQUET LOCATION '{LOC}'
""")
spark.sql("MSCK REPAIR TABLE t_ext2")
print(f"[准备] 数据源 t_ext2 分区数 = {num('SELECT COUNT(*) FROM (SELECT 1 FROM t_ext2 GROUP BY order_date) x')}")

# 分桶表：注意 CLUSTERED BY 写在列定义之后
spark.sql("DROP TABLE IF EXISTS dwd_bucket")
spark.sql(f"""
CREATE TABLE dwd_bucket (
    order_id INT, item_id INT, user_id INT, product_id INT, category STRING,
    region_name STRING, order_status STRING, quantity INT, unit_price DOUBLE,
    amount DECIMAL(12,2), age_group STRING, order_date STRING
)
CLUSTERED BY (user_id) INTO 8 BUCKETS
STORED AS PARQUET
""")

try:
    spark.sql(f"""
    INSERT OVERWRITE TABLE dwd_bucket
    SELECT {COLS}, order_date FROM t_ext2 WHERE order_date = '{DAY}'
    """)
    print("[1] 分桶写成功")
except Exception as e:
    print(f"[1] 分桶写失败（不中断）：{type(e).__name__}: {str(e)[:200]}")

loc = (spark.sql("DESCRIBE FORMATTED dwd_bucket")
       .filter("col_name = 'Location'").collect()[0]["data_type"]).strip()
loc = loc.replace("file:", "") if loc.startswith("file:") else loc
if os.path.isdir(loc):
    # 分桶表的文件名形如 00000_0_part-00000-xxx.parquet，下划线前的前缀就是桶号
    names = [f for f in os.listdir(loc) if ".parquet" in f]
    buckets = sorted({f.split("_")[0] for f in names})
    print(f"[2] 桶目录 {loc}")
    print(f"    桶数（按文件名前缀）= {len(buckets)}（预期 8）→ {buckets}")
    for b in buckets:
        n = sum(1 for f in names if f.startswith(b + "_"))
        print(f"      桶 {b}：{n} 个 parquet 文件")
else:
    print(f"[2] 目录不存在：{loc}")

# 分桶后的行数必须和源表当天一致
try:
    rows = num("SELECT COUNT(*) FROM dwd_bucket")
    src_rows = num(f"SELECT COUNT(*) FROM t_ext2 WHERE order_date = '{DAY}'")
    print(f"[3] 分桶表行数 = {rows:,}，源表当天 = {src_rows:,}（应相等）")
except Exception as e:
    print(f"[3] 行数查看失败：{str(e)[:120]}")

print("\n" + "=" * 76)
print("实操 3：动态分区 + 分区裁剪")
print("=" * 76)

spark.sql("DROP TABLE IF EXISTS dwd_dyn")
spark.sql(f"""
CREATE TABLE dwd_dyn (
    order_id INT, item_id INT, user_id INT, product_id INT, category STRING,
    region_name STRING, order_status STRING, quantity INT, unit_price DOUBLE,
    amount DECIMAL(12,2), age_group STRING
) PARTITIONED BY (order_date STRING) STORED AS PARQUET
""")

# 动态分区：不写死分区值，由 SELECT 的最后一列决定
spark.sql(f"""
INSERT OVERWRITE TABLE dwd_dyn PARTITION (order_date)
SELECT {COLS}, order_date FROM t_ext2
WHERE order_date IN ('2026-01-01', '2026-01-02', '2026-01-03')
""")
n_part = num("SELECT COUNT(*) FROM (SELECT 1 FROM dwd_dyn GROUP BY order_date) x")
print(f"[4] 动态分区插入后，dwd_dyn 分区数 = {n_part}（预期 3，只写这三天）")

spark.sql("""
SELECT order_date, COUNT(*) AS cnt
FROM dwd_dyn GROUP BY order_date ORDER BY order_date
""").show(truncate=False)

print("[5] EXPLAIN 看分区裁剪（PartitionFilters 里出现 order_date 就说明生效）")
spark.sql(f"""
EXPLAIN SELECT COUNT(*) FROM dwd_dyn WHERE order_date = '2026-01-02'
""").show(truncate=False)

spark.stop()
print("\n" + "=" * 76)
print("结论三句（抄到纸上）：")
print("  1. 分区 = 目录级切分，给「按范围过滤」用（order_date 一天一目录）")
print("  2. 分桶 = 文件级 hash 切分，给「按 key 对齐 join」和抽样用（user_id % 8）")
print("  3. 动态分区 = 分区值不由你写死，而是来自 SELECT 的最后一列，所以能一次写多天")
print("=" * 76)
