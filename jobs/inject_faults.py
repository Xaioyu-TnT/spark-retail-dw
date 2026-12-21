# -*- coding: utf-8 -*-
"""故障注入测试：验证「5 条断言本身有没有用」。

关键点：这里直接 import check_quality.py 使用的同一组函数，而不是另写一套
「重新实现的检查」。因此故障被拦住，证明的是实际质量门里的断言能拦住坏数据。

故障类型：重复主键、负金额、金额算错、空值、缺分区、基线偏差、丢行。
用法：python jobs/inject_faults.py
输出：控制台 + <repo>/docs/quality_report.md；全部拦住才退出 0。
"""
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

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
DOCS = str(Path(__file__).resolve().parents[1] / "docs")

BASELINE = 120322
TOL = 0.01

spark = (SparkSession.builder.appName("inject_faults")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

dwd = spark.read.parquet(f"{WH}/dwd_order_detail").cache()
total = dwd.count()
source_counts = read_source_counts(RAW)
expected_dates = read_orders_dates(spark, RAW)
ods_counts = {
    "orders": spark.read.parquet(f"{WH}/ods_orders").count(),
    "order_items": spark.read.parquet(f"{WH}/ods_order_items").count(),
    "users": spark.read.parquet(f"{WH}/ods_users").count(),
    "products": spark.read.parquet(f"{WH}/ods_products").count(),
    "region": spark.read.parquet(f"{WH}/ods_region").count(),
}
sample_order = dwd.select("order_id").first()[0]
records = []


def run(case, inject_desc, check_name, result, expect_fail=True):
    """result 是 (passed, detail)；expect_fail=True 时期望断言 FAIL（passed=False）。"""
    passed, detail = result
    t0 = time.time()
    caught = (not passed) if expect_fail else passed
    records.append({
        "case": case,
        "inject": inject_desc,
        "check": check_name,
        "detail": detail,
        "result": "PASS（断言未触发）" if passed else "FAIL（已拦截）",
        "caught": caught,
    })
    flag = "OK " if caught else "MISS"
    print(f"[{flag}] {case:<10} {check_name:<6} -> {'未触发' if passed else '已拦截'}")
    return caught


print("=" * 66)
print(f"基线：DWD {total:,} 行，源日期 {len(expected_dates)} 天；源表 {source_counts}")
print("=" * 66)

# ---------- 1) 重复主键 ----------
fault = dwd.union(dwd.limit(10))
run("重复主键", "把 10 行复制一份再 union 回来", "唯一性", validate_uniqueness(fault))

# ---------- 2) 负金额 ----------
fault = dwd.withColumn(
    "amount",
    F.when(F.col("order_id") == sample_order, F.lit(-1).cast("decimal(12,2)"))
     .otherwise(F.col("amount")))
run("负金额", "把一个订单的金额改成 -1", "有效性", validate_validity(fault))

# ---------- 3) 金额与数量×单价不一致 ----------
fault = dwd.withColumn(
    "amount",
    F.when(F.col("order_id") == sample_order, F.col("amount") + 100)
     .otherwise(F.col("amount")))
run("金额算错", "把一个订单金额 +100，与数量×单价对不上", "有效性", validate_validity(fault))

# ---------- 4) 空值 ----------
fault = dwd.withColumn(
    "category",
    F.when(F.col("order_id") == sample_order, F.lit(None).cast("string"))
     .otherwise(F.col("category")))
run("空值", "把一个订单的 category 置空", "有效性", validate_validity(fault))

# ---------- 5) 缺一天分区 ----------
drop_day = sorted(expected_dates)[len(expected_dates) // 2]
fault = dwd.filter(F.col("order_date") != drop_day)
run("缺分区", f"删掉 {drop_day} 这一天的全部数据", "时效性",
    validate_timeliness(fault, expected_dates))

# ---------- 6) 基线偏差（+1500 行 ≈ +1.25%，超 ±1%） ----------
fault = dwd.union(dwd.limit(1500))
run("基线偏差", "多塞 1500 行（约 +1.25%），超过 ±1% 容差", "一致性",
    validate_consistency(fault.count(), BASELINE, TOL))

# ---------- 7) 丢行（完整性，作用于 ODS） ----------
fault_ods_counts = dict(ods_counts)
fault_ods_counts["orders"] -= 100
run("丢行", "ODS 丢掉 100 行，完整性对不上", "完整性",
    validate_completeness(fault_ods_counts, source_counts))

# ---------- 汇总 ----------
caught = sum(1 for r in records if r["caught"])
print("=" * 66)
print(f"故障注入结果：{len(records)} 类故障，{caught} 类被断言拦截")
print("=" * 66)

os.makedirs(DOCS, exist_ok=True)
lines = [
    "# 数据质量测试报告（故障注入验证）", "",
    f"- 生成时间：{time.strftime('%Y-%m-%d %H:%M:%S')}",
    f"- 被测对象：`dwd_order_detail`（{BASELINE:,} 行基线 / {len(expected_dates)} 个源日期）",
    "- 测试方法：故障注入直接调用 `check_quality.py` 使用的 `jobs/quality_checks.py`，不是另写一套检查",
    f"- 结果：**{caught}/{len(records)} 类故障全部被拦截**", "",
    "| # | 故障类型 | 注入方式 | 对应断言 | 断言结果 | 详细 | 是否拦截 |",
    "|---|---|---|---|---|---|---|",
]
for i, r in enumerate(records, 1):
    lines.append(f"| {i} | {r['case']} | {r['inject']} | {r['check']} | "
                 f"{r['result']} | {r['detail']} | {'是' if r['caught'] else '**否**'} |")
lines += ["", "## 结论", "",
          "质量门用的同一组断言函数能拦住每类坏数据；失败时 `check_quality.py` 退出码非 0，"
          "调度层可据此阻断下游任务。", "",
          "## 复现方式", "",
          "```bash", "cd ~/spark-retail-dw && source ~/sparkenv/bin/activate",
          "python jobs/check_quality.py    # 正常链路：应 5/5 PASS",
          "python jobs/inject_faults.py    # 故障注入：应全部被拦截", "```"]
report = Path(DOCS) / "quality_report.md"
report.write_text("\n".join(lines) + "\n", encoding="utf-8")
print(f"报告已写入 {report}")

dwd.unpersist()
spark.stop()
raise SystemExit(0 if caught == len(records) else 1)
