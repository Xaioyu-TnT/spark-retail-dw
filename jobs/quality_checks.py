# -*- coding: utf-8 -*-
"""Five data-quality assertions shared by check_quality.py and inject_faults.py.

Keeping the assertion logic here means fault injection tests the *same*
functions that run in production quality checks, not a reimplementation.
"""
from pathlib import Path

from pyspark.sql import functions as F


CSV_TO_ODS = {
    "orders": "ods_orders",
    "order_items": "ods_order_items",
    "users": "ods_users",
    "products": "ods_products",
    "region": "ods_region",
}


def count_csv_rows(path):
    """源 CSV 行数（扣掉表头；本项目的 CSV 不含跨行字段）。"""
    with open(path, "r", encoding="utf-8", errors="ignore") as fh:
        return max(sum(1 for _ in fh) - 1, 0)


def read_source_counts(raw_dir):
    return {name: count_csv_rows(f"{raw_dir}/{name}.csv") for name in CSV_TO_ODS}


def read_orders_dates(spark, raw_dir):
    """从源 orders.csv 读取预期日期集合；不用 DWD 自身反推预期天数。"""
    df = (spark.read.csv(f"{raw_dir}/orders.csv", header=True, inferSchema=True)
          .select(F.to_date("order_date").alias("order_date")))
    return {r["order_date"] for r in df.distinct().collect() if r["order_date"] is not None}


def validate_completeness(ods_counts, source_counts):
    """完整性：5 张 ODS 表行数分别等于对应源 CSV 行数。"""
    parts = []
    passed = True
    for name, ods_name in CSV_TO_ODS.items():
        expected = source_counts.get(name)
        actual = ods_counts.get(name)
        ok = actual == expected
        passed = passed and ok
        parts.append(f"{ods_name} {actual:,} 行{'=' if ok else '!='}源 {expected:,} 行")
    return passed, "；".join(parts)


def validate_uniqueness(dwd):
    total = dwd.count()
    distinct = dwd.select("order_id", "item_id").distinct().count()
    duplicates = total - distinct
    return duplicates == 0, f"总行数 {total:,} vs 主键去重 {distinct:,}（重复 {duplicates}）"


def validate_validity(dwd):
    """有效性：无非空缺失、状态均为 paid、数量和单价为正、金额与乘积一致。"""
    null_condition = None
    for column in dwd.columns:
        condition = F.col(column).isNull()
        null_condition = condition if null_condition is None else null_condition | condition

    null_rows = dwd.filter(null_condition).count() if null_condition is not None else 0
    bad_status = dwd.filter(F.col("order_status") != "paid").count()
    bad_quantity = dwd.filter(F.col("quantity") <= 0).count()
    bad_price = dwd.filter(F.col("unit_price") <= 0).count()
    bad_amount = dwd.filter(F.col("amount") <= 0).count()
    bad_calc = dwd.filter(
        F.abs(F.col("amount") - F.round(F.col("quantity") * F.col("unit_price"), 2)) > 0.01
    ).count()
    passed = all(x == 0 for x in (null_rows, bad_status, bad_quantity, bad_price, bad_amount, bad_calc))
    detail = (f"空值 {null_rows} 行；非 paid {bad_status} 行；数量<=0 {bad_quantity} 行；"
              f"单价<=0 {bad_price} 行；金额<=0 {bad_amount} 行；金额算错 {bad_calc} 行")
    return passed, detail


def validate_timeliness(dwd, expected_dates, partition_dir=None):
    """时效性：DWD 日期集合覆盖源日期，且分区目录存在、非空。"""
    expected = set(expected_dates)
    actual = {r["order_date"] for r in dwd.select("order_date").distinct().collect()
              if r["order_date"] is not None}
    missing = sorted(expected - actual)
    extra = sorted(actual - expected)

    missing_dirs = []
    empty_parts = []
    if partition_dir is not None:
        root = Path(partition_dir)
        physical = set()
        if root.exists():
            for part in root.glob("order_date=*"):
                if not part.is_dir():
                    continue
                physical.add(part.name)
                files = [p for p in part.rglob("*.parquet") if p.is_file() and p.stat().st_size > 0]
                if not files:
                    empty_parts.append(part.name)
        expected_names = {f"order_date={d.isoformat()}" for d in expected}
        missing_dirs = sorted(expected_names - physical)

    passed = not missing and not extra and not missing_dirs and not empty_parts
    detail = (f"源日期 {len(expected)} 天，DWD {len(actual)} 天；"
              f"缺失 {len(missing)} 天，多出 {len(extra)} 天")
    if partition_dir is None:
        detail += "；分区目录未校验（DataFrame 注入）"
    else:
        detail += (f"；缺分区目录 {len(missing_dirs)} 个，"
                   f"空分区 {len(empty_parts)} 个")
    if missing:
        detail += f"（缺失示例：{', '.join(d.isoformat() for d in missing[:3])}）"
    return passed, detail


def validate_consistency(total_rows, baseline_rows, tolerance):
    if not baseline_rows:
        return False, "基线行数未设置"
    diff = abs(total_rows - baseline_rows) / baseline_rows
    return (diff <= tolerance,
            f"总行数 {total_rows:,} vs 基线 {baseline_rows:,}（偏差 {diff * 100:.2f}%，阈值 {tolerance * 100:.0f}%）")
