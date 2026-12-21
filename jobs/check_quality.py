# -*- coding: utf-8 -*-
"""数据质量校验：在 ETL 之后跑一遍，任一条失败就以非 0 退出，让调度阻断下游。

五条断言：
    1) 完整性：5 张 ODS 表行数分别等于对应源 CSV 行数
    2) 唯一性：DWD 的 order_id + item_id 组合不重复
    3) 有效性：DWD 无空值、仅 paid、数量/单价/金额 > 0，且金额 = 数量 × 单价
    4) 时效性：DWD 日期集合覆盖源 orders.csv 的日期集合，分区目录存在且非空
    5) 一致性：DWD 总行数与基线偏差 ≤ 1%

用法：
    python jobs/check_quality.py
    echo $?          # 0 = 全部通过，1 = 有失败项
"""
import os
import sys
import time

from pyspark.sql import SparkSession

from quality_checks import (
    read_orders_dates,
    read_source_counts,
    validate_completeness,
    validate_consistency,
    validate_timeliness,
    validate_uniqueness,
    validate_validity,
)

BASE = os.environ.get("DW_BASE", "/home/data/bigdata/jobs")
WH = f"{BASE}/warehouse_v2"
RAW = f"{BASE}/raw"

baseline_rows = int(os.environ.get("BASELINE_ROWS", 120322))
tolerance = float(os.environ.get("TOLERANCE", 0.01))

spark = (SparkSession.builder.appName("check_quality")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

results = []


def check(name, passed, detail):
    results.append((name, passed, detail))
    flag = "PASS" if passed else "FAIL"
    print(f"[{flag}] {name:<12} {detail}")
    return passed


t0 = time.time()
print("[INFO] 预期日期从源 orders.csv 读取，不用 DWD 自身反推。")
expected_dates = read_orders_dates(spark, RAW)
source_counts = read_source_counts(RAW)
print(f"[INFO] 源日期 {len(expected_dates)} 天；源表行数 {source_counts}")

# ---------- 1) 完整性 ----------
ods_counts = {}
for name, table in (("orders", "ods_orders"), ("order_items", "ods_order_items"),
                    ("users", "ods_users"), ("products", "ods_products"), ("region", "ods_region")):
    ods_counts[name] = spark.read.parquet(f"{WH}/{table}").count()
check("完整性", *validate_completeness(ods_counts, source_counts))

# ---------- 2) 唯一性 ----------
dwd = spark.read.parquet(f"{WH}/dwd_order_detail")
total = dwd.count()
check("唯一性", *validate_uniqueness(dwd))

# ---------- 3) 有效性 ----------
check("有效性", *validate_validity(dwd))

# ---------- 4) 时效性（预期日期 + 分区目录） ----------
check("时效性", *validate_timeliness(dwd, expected_dates, f"{WH}/dwd_order_detail"))

# ---------- 5) 一致性 ----------
check("一致性", *validate_consistency(total, baseline_rows, tolerance))

spark.stop()

passed = sum(1 for _, p, _ in results if p)
print(f"\n{'=' * 60}")
print(f"校验结果：{passed}/{len(results)} 通过，耗时 {time.time() - t0:.1f} 秒")
print("=" * 60)

if passed != len(results):
    print("有校验未通过，下游任务应被阻断（退出码 1）")
    sys.exit(1)
print("全部通过，下游可以继续（退出码 0）")
sys.exit(0)
