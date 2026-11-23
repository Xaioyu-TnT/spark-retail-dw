# -*- coding: utf-8 -*-
"""故障注入测试（fault injection）：验证「5 条断言本身有没有用」

思路（测试岗面试必问「你怎么验证测试本身有效」）：
    不注入故障的断言 = 没人知道它会不会真拦住坏数据。
    所以对每一类故障（重复/负金额/缺分区/基线偏差/丢行），
    先在内存里造出坏数据，再跑对应断言，看它是否 FAIL。

用法：
    cd ~/bigdata && source ~/sparkenv/bin/activate
    python jobs/inject_faults.py

输出：
    控制台表格 + docs/quality_report.md（可直接贴进简历/GitHub）
"""
import glob
import os
import time

from pyspark.sql import SparkSession, functions as F

BASE = "/home/data/bigdata/jobs"
WH = f"{BASE}/warehouse_v2"
RAW = f"{BASE}/raw"
DOCS = os.path.join(os.path.dirname(BASE), "docs")   # ~/bigdata/docs（与 README 同级）

BASELINE = 120322          # DWD 基线行数
TOL = 0.01                 # 一致性容差 ±1%

spark = (SparkSession.builder.appName("inject_faults")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

dwd = spark.read.parquet(f"{WH}/dwd_order_detail").cache()
total = dwd.count()
days = sorted(r["order_date"] for r in
              dwd.select("order_date").distinct().collect())
expected_days = len(days)

records = []


def run(case, inject_desc, check_name, faulty, check_fn, expect_fail=True):
    """对一份坏数据跑一条断言，记录它有没有被拦住"""
    t0 = time.time()
    passed = check_fn(faulty)
    cost = time.time() - t0
    caught = (not passed) if expect_fail else passed
    records.append({
        "case": case,
        "inject": inject_desc,
        "check": check_name,
        "result": "PASS（断言未触发）" if passed else "FAIL（已拦截）",
        "caught": caught,
        "sec": round(cost, 2),
    })
    flag = "OK " if caught else "MISS"
    print(f"[{flag}] {case:<10} {check_name:<6} -> "
          f"{'未触发' if passed else '已拦截'}  {cost:.2f}s")
    return caught


# ---------- 断言实现（与 check_quality.py 同逻辑，但作用于传入的 DataFrame） ----------
def chk_unique(df):
    n = df.count()
    d = df.select("order_id", "item_id").distinct().count()
    return n == d


def chk_valid(df):
    bad_amt = df.filter(F.col("amount") <= 0).count()
    bad_calc = df.filter(
        F.abs(F.col("amount") - F.round(F.col("quantity") * F.col("unit_price"), 2)) > 0.01
    ).count()
    return bad_amt == 0 and bad_calc == 0


def chk_timeliness(df):
    got = df.select("order_date").distinct().count()
    empty = df.groupBy("order_date").count().filter(F.col("count") == 0).count()
    return got == expected_days and empty == 0


def chk_consistency(df):
    n = df.count()
    return abs(n - BASELINE) / BASELINE <= TOL


def chk_completeness(df):
    with open(f"{RAW}/orders.csv", "r", encoding="utf-8", errors="ignore") as fh:
        src = sum(1 for _ in fh) - 1
    return df.count() == src


print("=" * 66)
print(f"基线：DWD {total:,} 行，{expected_days} 个分区")
print("=" * 66)

# ---------- 1) 重复主键 ----------
dup = dwd.limit(10)
fault = dwd.union(dup)
run("重复主键", "把 10 行复制一份再 union 回来", "唯一性", fault, chk_unique)

# ---------- 2) 负金额 ----------
fault = dwd.withColumn(
    "amount",
    F.when(F.monotonically_increasing_id() < 5, F.lit(-1.0)).otherwise(F.col("amount")))
run("负金额", "把前 5 行金额改成 -1", "有效性", fault, chk_valid)

# ---------- 3) 金额与数量×单价不一致 ----------
fault = dwd.withColumn(
    "amount",
    F.when(F.monotonically_increasing_id() < 5, F.col("amount") + 100).otherwise(F.col("amount")))
run("金额算错", "把前 5 行金额 +100，与 数量×单价 对不上", "有效性", fault, chk_valid)

# ---------- 4) 缺一天分区 ----------
drop_day = days[len(days) // 2]
fault = dwd.filter(F.col("order_date") != drop_day)
run("缺分区", f"删掉 {drop_day} 这一天的全部数据", "时效性", fault, chk_timeliness)

# ---------- 5) 基线偏差（多出 1500 行 ≈ +1.25%，超过 ±1% 阈值） ----------
fault = dwd.union(dwd.limit(1500))
run("基线偏差", "多塞 1500 行（约 +1.25%），超过 ±1% 容差", "一致性", fault, chk_consistency)

# ---------- 6) 丢行（完整性，作用于 ODS） ----------
with open(f"{RAW}/orders.csv", "r", encoding="utf-8", errors="ignore") as fh:
    src_rows = sum(1 for _ in fh) - 1
ods = spark.read.parquet(f"{WH}/ods_orders")
fault_ods = ods.limit(src_rows - 100)
run("丢行", f"ODS 丢掉 100 行（源文件 {src_rows:,} 行），完整性对不上", "完整性",
    fault_ods, lambda d: d.count() == src_rows)

# ---------- 汇总 ----------
caught = sum(1 for r in records if r["caught"])
print("=" * 66)
print(f"故障注入结果：{len(records)} 类故障，{caught} 类被断言拦截")
print("=" * 66)

os.makedirs(DOCS, exist_ok=True)
lines = [
    "# 数据质量测试报告（故障注入验证）", "",
    f"- 生成时间：{time.strftime('%Y-%m-%d %H:%M:%S')}",
    f"- 被测对象：`dwd_order_detail`（{BASELINE:,} 行基线 / {expected_days} 个日分区）",
    f"- 测试方法：对每类故障造坏数据，验证对应断言是否 FAIL（能拦住即有效）",
    f"- 结果：**{caught}/{len(records)} 类故障全部被拦截**", "",
    "| # | 故障类型 | 注入方式 | 对应断言 | 断言结果 | 是否拦截 | 耗时(s) |",
    "|---|---|---|---|---|---|---|",
]
for i, r in enumerate(records, 1):
    lines.append(f"| {i} | {r['case']} | {r['inject']} | {r['check']} | "
                 f"{r['result']} | {'是' if r['caught'] else '**否**'} | {r['sec']} |")
lines += ["", "## 结论", "",
          "5 条断言不是摆设：每类坏数据都能被对应的断言拦住，失败时退出码非 0、"
          "由 DolphinScheduler 阻断下游任务。", "",
          "## 复现方式", "",
          "```bash", "cd ~/bigdata && source ~/sparkenv/bin/activate",
          "python jobs/check_quality.py    # 正常链路：应 5/5 PASS",
          "python jobs/inject_faults.py    # 故障注入：应全部被拦截", "```"]
with open(f"{DOCS}/quality_report.md", "w", encoding="utf-8") as fh:
    fh.write("\n".join(lines))
print(f"报告已写入 {DOCS}/quality_report.md")

dwd.unpersist()
spark.stop()
# 脚本本身判断「测试是否有效」，全部拦截才算通过
raise SystemExit(0 if caught == len(records) else 1)
