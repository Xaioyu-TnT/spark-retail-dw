# -*- coding: utf-8 -*-
"""SCD2 拉链表实操：dim_user_zip（缓慢变化维 Type 2）

要解决的事：用户维度的属性（region_name / age_group）会变，直接覆盖就丢了历史，
每天存一份全量快照又太占地方。拉链表的做法是「每条记录带生效日 + 失效日」，
属性一变就把旧记录关链、再开一条新链，历史于是串成一条链。

本脚本跑两段：
  A 段（可核对）：6 个用户、5 天快照，人工埋了 5 处变更，每天都断言
  B 段（真实数据）：用 dwd_order_detail 反推 5 天「as of」用户快照，同一套拉链逻辑再跑一遍

跑法：
    source ~/sparkenv/bin/activate
    cd ~/bigdata && python jobs/scd2_dim_user_zip.py

注意：脚本每次先删 hive_meta。Derby 元数据库只允许单连接，删掉再跑省得被锁。
"""
import os
import shutil
from pyspark.sql import SparkSession

BASE = "/home/data/bigdata/jobs"
META = f"{BASE}/hive_meta"
TMP = f"{BASE}/_scd2_tmp"
FAR = "9999-12-31"          # 未失效记录的结束日，不用 NULL（原因见讲解第 3 节）

if os.path.exists(META):
    shutil.rmtree(META, ignore_errors=True)

# 上次跑崩会留下表和目录，但 Spark 的 Derby 元数据每次是新建的，
# 于是「目录在、元数据没」→ Spark 3.5 拒绝建表（LOCATION_ALREADY_EXISTS）。
# 这三张是 demo 表，直接连目录一起清掉最省事。
for _t in ("ods_user_snap_demo", "dim_user_zip_demo", "dim_user_zip_real"):
    _d = f"{BASE}/hive_warehouse/{_t}"
    if os.path.isdir(_d):
        shutil.rmtree(_d, ignore_errors=True)
        print(f"[清] 残留目录已删：{_d}")

spark = (SparkSession.builder
         .appName("scd2_dim_user_zip")
         .config("spark.sql.warehouse.dir", f"{BASE}/hive_warehouse")
         .config("spark.sql.catalogImplementation", "hive")
         .config("javax.jdo.option.ConnectionURL",
                 f"jdbc:derby:;databaseName={META}/metastore_db;create=true")
         .enableHiveSupport()
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def show(title, sql, n=20):
    print(f"\n=== {title} ===")
    spark.sql(sql).show(n, truncate=False)


def num(sql):
    return spark.sql(sql).collect()[0][0]


def expect(label, sql, want):
    got = num(sql)
    print(f"[{'OK  ' if got == want else 'FAIL'}] {label}：实际 {got} / 预期 {want}")
    assert got == want, f"{label} 不符合预期：got={got} want={want}"


# ---------------------------------------------------------------------------
# 拉链表核心 SQL：一条语句同时做「关链」和「开链」
#   cur       —— 当前有效区（end_date = 9999-12-31）
#   today     —— 今日快照
#   changed   —— 属性变了的用户
#   new_users —— 今天第一次出现的用户
#   upsert    —— 两条合起来 = 今天要新开的链
# 旧记录：命中的关链（end_date = 昨天，is_current = 0），没命中的原样保留
# 新记录：upsert 全部以今天为 start_date、9999 为 end_date、is_current = 1 插入
# ---------------------------------------------------------------------------
ZIP_SQL = """
WITH cur AS (
    SELECT user_id, region_name, age_group, start_date, end_date
    FROM {zip_tbl}
    WHERE end_date = '{far}'
),
today AS (
    SELECT user_id, region_name, age_group FROM {src}
),
changed AS (
    SELECT t.user_id, t.region_name, t.age_group
    FROM today t
    JOIN cur c ON t.user_id = c.user_id
    WHERE t.region_name <> c.region_name OR t.age_group <> c.age_group
),
new_users AS (
    SELECT t.user_id, t.region_name, t.age_group
    FROM today t
    LEFT JOIN cur c ON t.user_id = c.user_id
    WHERE c.user_id IS NULL
),
upsert AS (
    SELECT user_id, region_name, age_group FROM changed
    UNION ALL
    SELECT user_id, region_name, age_group FROM new_users
)
SELECT z.user_id,
       z.region_name,
       z.age_group,
       z.start_date,
       -- 只关「还在有效区」且今天变了的；已经关过的历史行原样保留
       CASE WHEN z.end_date = '{far}' AND u.user_id IS NOT NULL
            THEN '{yday}' ELSE z.end_date END AS end_date,
       CASE WHEN z.end_date = '{far}' AND u.user_id IS NOT NULL
            THEN 0 ELSE z.is_current END      AS is_current
FROM {zip_tbl} z
LEFT JOIN (SELECT DISTINCT user_id FROM upsert) u ON z.user_id = u.user_id
UNION ALL
SELECT user_id, region_name, age_group, '{day}' AS start_date, '{far}' AS end_date, 1 AS is_current
FROM upsert
"""


def zip_day(zip_tbl, src, day, yday):
    """把 src（今日快照）并进 zip_tbl。yday 是 day 的前一天，用作旧记录的 end_date"""
    df = spark.sql(ZIP_SQL.format(zip_tbl=zip_tbl, src=src, day=day, yday=yday, far=FAR))
    out = f"{TMP}/{zip_tbl}"                          # 先落地，避免边读边覆盖同一张表
    df.write.mode("overwrite").parquet(out)
    spark.read.parquet(out).createOrReplaceTempView("_zip_result")
    spark.sql(f"INSERT OVERWRITE TABLE {zip_tbl} SELECT * FROM _zip_result")


def checks(tbl):
    """三条质量断言：当前区不重复、区间不重叠、链不断"""
    show("断言 1｜每人当前有效行数必须 = 1（结果为空才算通过）", f"""
        SELECT user_id, COUNT(*) AS cur_rows
        FROM {tbl}
        WHERE end_date = '{FAR}'
        GROUP BY user_id
        HAVING COUNT(*) > 1
    """)
    show("断言 2｜同一用户的区间不能重叠（结果为空才算通过）", f"""
        SELECT a.user_id, a.start_date, a.end_date, b.start_date, b.end_date
        FROM {tbl} a
        JOIN {tbl} b
          ON a.user_id = b.user_id
         AND a.start_date < b.start_date
         AND a.end_date  >= b.start_date
    """)
    show("断言 3｜链必须首尾相接：上一段 end_date + 1 天 = 下一段 start_date（结果为空才算通过）", f"""
        SELECT user_id, start_date, end_date, prev_end
        FROM (
            SELECT user_id, start_date, end_date,
                   LAG(end_date) OVER (PARTITION BY user_id ORDER BY start_date) AS prev_end
            FROM {tbl}
        ) t
        WHERE prev_end IS NOT NULL
          AND date_add(prev_end, 1) <> start_date
    """)


# ===========================================================================
# A 段：6 个用户、5 天快照，人工埋 5 处变更，所有数字可逐条核对
# ===========================================================================
print("=" * 78)
print("A 段｜造数演示（6 个用户 / 5 天 / 5 处变更）")
print("=" * 78)

spark.sql("DROP TABLE IF EXISTS ods_user_snap_demo")
spark.sql("DROP TABLE IF EXISTS dim_user_zip_demo")
spark.sql("""
CREATE TABLE ods_user_snap_demo (
    user_id     STRING,
    region_name STRING,
    age_group   STRING,
    dt          STRING
) STORED AS PARQUET
""")
spark.sql("""
CREATE TABLE dim_user_zip_demo (
    user_id     STRING,
    region_name STRING,
    age_group   STRING,
    start_date  STRING,
    end_date    STRING,
    is_current  INT
) STORED AS PARQUET
""")

# (dt, user, region, age)：u2 第 2 天换地区，u6 第 2 天换年龄段，u1 第 3 天换年龄段，
# u7 第 4 天首次出现，u3 与 u5 第 5 天各变一处
rows = [
    ("2026-01-01", "u1", "杭州", "25-34"), ("2026-01-01", "u2", "杭州", "18-24"),
    ("2026-01-01", "u3", "上海", "25-34"), ("2026-01-01", "u4", "南京", "35-44"),
    ("2026-01-01", "u5", "杭州", "18-24"), ("2026-01-01", "u6", "上海", "25-34"),

    ("2026-01-02", "u1", "杭州", "25-34"), ("2026-01-02", "u2", "上海", "18-24"),
    ("2026-01-02", "u3", "上海", "25-34"), ("2026-01-02", "u4", "南京", "35-44"),
    ("2026-01-02", "u5", "杭州", "18-24"), ("2026-01-02", "u6", "上海", "45-54"),

    ("2026-01-03", "u1", "杭州", "35-44"), ("2026-01-03", "u2", "上海", "18-24"),
    ("2026-01-03", "u3", "上海", "25-34"), ("2026-01-03", "u4", "南京", "35-44"),
    ("2026-01-03", "u5", "杭州", "18-24"), ("2026-01-03", "u6", "上海", "45-54"),

    ("2026-01-04", "u1", "杭州", "35-44"), ("2026-01-04", "u2", "上海", "18-24"),
    ("2026-01-04", "u3", "上海", "25-34"), ("2026-01-04", "u4", "南京", "35-44"),
    ("2026-01-04", "u5", "杭州", "18-24"), ("2026-01-04", "u6", "上海", "45-54"),
    ("2026-01-04", "u7", "宁波", "18-24"),

    ("2026-01-05", "u1", "杭州", "35-44"), ("2026-01-05", "u2", "上海", "18-24"),
    ("2026-01-05", "u3", "上海", "45-54"), ("2026-01-05", "u4", "南京", "35-44"),
    ("2026-01-05", "u5", "上海", "18-24"), ("2026-01-05", "u6", "上海", "45-54"),
    ("2026-01-05", "u7", "宁波", "18-24"),
]
snap = (spark.createDataFrame(rows, ["dt", "user_id", "region_name", "age_group"])
        .select("user_id", "region_name", "age_group", "dt"))   # 顺序必须与建表一致
snap.write.mode("append").insertInto("ods_user_snap_demo")

demo_days = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05"]
want = {"2026-01-01": (6, 6), "2026-01-02": (8, 6), "2026-01-03": (9, 6),
        "2026-01-04": (10, 7), "2026-01-05": (12, 7)}

print("\n逐日装载（总行数 / 当前有效行数）：")
for i, d in enumerate(demo_days):
    prev = demo_days[i - 1] if i > 0 else "1970-01-01"
    src = (f"(SELECT user_id, region_name, age_group FROM ods_user_snap_demo "
           f"WHERE dt = '{d}') t_snap")
    zip_day("dim_user_zip_demo", src, d, prev)
    rows_n = num("SELECT COUNT(*) FROM dim_user_zip_demo")
    cur_n = num(f"SELECT COUNT(*) FROM dim_user_zip_demo WHERE end_date = '{FAR}'")
    w_r, w_c = want[d]
    ok = (rows_n, cur_n) == (w_r, w_c)
    print(f"  [{'OK  ' if ok else 'FAIL'}] {d}：总行数 {rows_n}（预期 {w_r}）"
          f"　当前有效 {cur_n}（预期 {w_c}）")
    assert ok, f"{d} 不符：got=({rows_n},{cur_n}) want=({w_r},{w_c})"

show("最终拉链表（按 user_id、start_date 排）", """
    SELECT user_id, region_name, age_group, start_date, end_date, is_current
    FROM dim_user_zip_demo ORDER BY user_id, start_date
""", 20)

show("u2 的完整变更历史（换过一次地区，所以 2 条链）", """
    SELECT user_id, region_name, age_group, start_date, end_date, is_current
    FROM dim_user_zip_demo WHERE user_id = 'u2' ORDER BY start_date
""")

show("每个用户的链数（u1/u2/u3/u5/u6 各 2 条，u4/u7 各 1 条）", """
    SELECT user_id, COUNT(*) AS chain_cnt
    FROM dim_user_zip_demo GROUP BY user_id ORDER BY user_id
""")

print("\n时间旅行（as-of）查询：任意一天拉出来的完整快照")
asof_want = {"2026-01-01": 6, "2026-01-02": 6, "2026-01-03": 6,
             "2026-01-04": 7, "2026-01-05": 7}
for d in demo_days:
    n = num(f"""
        SELECT COUNT(*) FROM dim_user_zip_demo
        WHERE start_date <= '{d}' AND end_date >= '{d}'
    """)
    ok = n == asof_want[d]
    print(f"  [{'OK  ' if ok else 'FAIL'}] {d} 的有效用户数 = {n}（预期 {asof_want[d]}）")
    assert ok, f"as-of {d} 不符：got={n} want={asof_want[d]}"

show("as-of 2026-01-04 的明细（u1 已是 35-44，u7 已出现，u3 还是 25-34）", """
    SELECT user_id, region_name, age_group, start_date, end_date
    FROM dim_user_zip_demo
    WHERE start_date <= '2026-01-04' AND end_date >= '2026-01-04'
    ORDER BY user_id
""")

print("\n幂等验证：同一天重跑一次，行数不能变（否则就是重复开链）")
before = num("SELECT COUNT(*) FROM dim_user_zip_demo")
zip_day("dim_user_zip_demo",
        "(SELECT user_id, region_name, age_group FROM ods_user_snap_demo "
        "WHERE dt = '2026-01-05') t_snap", "2026-01-05", "2026-01-04")
after = num("SELECT COUNT(*) FROM dim_user_zip_demo")
print(f"  [{'OK  ' if before == after else 'FAIL'}] 重跑前 {before} 行，重跑后 {after} 行")
assert before == after, "重跑不幂等：检查 changed 是不是只看当前有效区、以及旧记录有没有被重复关链"

checks("dim_user_zip_demo")

# ===========================================================================
# B 段：真实数据（dwd_order_detail 反推 5 天 as-of 用户快照）
# ===========================================================================
print("\n" + "=" * 78)
print("B 段｜真实数据：dwd_order_detail 反推 5 天用户快照，同一套拉链再跑一遍")
print("=" * 78)

spark.sql("DROP TABLE IF EXISTS dim_user_zip_real")
spark.sql("""
CREATE TABLE dim_user_zip_real (
    user_id     STRING,
    region_name STRING,
    age_group   STRING,
    start_date  STRING,
    end_date    STRING,
    is_current  INT
) STORED AS PARQUET
""")

dwd = spark.read.parquet(f"{BASE}/warehouse_v2/dwd_order_detail")
dwd.createOrReplaceTempView("dwd_view")
real_days = [r["order_date"] for r in
             dwd.select("order_date").distinct().orderBy("order_date").limit(5).collect()]
print("取前 5 个分区日：", real_days)

for i, d in enumerate(real_days):
    prev = real_days[i - 1] if i > 0 else "1970-01-01"
    # as-of 快照：用户在某天之前最后一次下单时带的属性，就是他那天在维度表里的值
    spark.sql(f"""
        SELECT CAST(user_id AS STRING) AS user_id, region_name, age_group
        FROM (
            SELECT user_id, region_name, age_group,
                   ROW_NUMBER() OVER (PARTITION BY user_id
                                      ORDER BY order_date DESC, order_id DESC) AS rn
            FROM dwd_view
            WHERE order_date <= '{d}'
        ) t
        WHERE rn = 1
    """).createOrReplaceTempView("snap_real")
    zip_day("dim_user_zip_real", "snap_real", d, prev)
    total = num("SELECT COUNT(*) FROM dim_user_zip_real")
    cur = num(f"SELECT COUNT(*) FROM dim_user_zip_real WHERE end_date = '{FAR}'")
    print(f"  {d}：总行数 {total}，当前有效 {cur}")

show("真实数据｜链长分布（2 条以上的就是发生过变更的用户）", """
    SELECT chain_cnt, COUNT(*) AS users FROM (
        SELECT user_id, COUNT(*) AS chain_cnt FROM dim_user_zip_real GROUP BY user_id
    ) t GROUP BY chain_cnt ORDER BY chain_cnt
""")
show("真实数据｜看一个真实用户的变更历史", """
    SELECT user_id, region_name, age_group, start_date, end_date, is_current
    FROM (
        SELECT user_id, COUNT(*) AS c FROM dim_user_zip_real GROUP BY user_id
    ) t
    JOIN dim_user_zip_real u USING (user_id)
    WHERE t.c >= 2
    ORDER BY u.user_id, u.start_date
    LIMIT 6
""")
checks("dim_user_zip_real")

spark.stop()
print("\n完成。重点看三处：A 段逐日行数、as-of 计数、断言 1/2/3 是否都返回空。")
