#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""实时链路质量门：跑一遍源库 / DWD / ADS / 事件窗口 / 维表 CDC 的硬校验。

用途：把之前的一次性 verify SQL 变成可重复执行、带退出码的质量门。
退出码：0 全部通过；1 有校验项失败；2 连接或 SQL 出错。

运行环境（VM）：
    ~/sparkenv/bin/python scripts/realtime_quality_gate.py
依赖：pymysql（sparkenv 已装）。连接参数可用 MYSQL_HOST / MYSQL_PORT /
MYSQL_USER / MYSQL_PASSWORD 覆盖，默认 cdc@localhost:3306。
"""
from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

import pymysql


EXPECTED_GMV = Decimal("931323579.76")
TOLERANCE = Decimal("0.01")


@dataclass
class Check:
    section: str
    name: str
    ok: bool
    expected: str
    actual: str


def parse_args():
    p = argparse.ArgumentParser(description="实时链路质量门")
    p.add_argument("--host", default=os.getenv("MYSQL_HOST", "localhost"))
    p.add_argument("--port", type=int, default=int(os.getenv("MYSQL_PORT", "3306")))
    p.add_argument("--user", default=os.getenv("MYSQL_USER", "cdc"))
    p.add_argument("--password", default=os.getenv("MYSQL_PASSWORD", "123456"))
    return p.parse_args()


def as_decimal(value):
    if value is None:
        return Decimal("0")
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def fmt_int(value):
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return str(value)


def fmt_money(value):
    d = as_decimal(value)
    if d is None:
        return str(value)
    return f"{d.quantize(Decimal('0.01')):,.2f}"


def qone(cur, sql):
    cur.execute(sql)
    row = cur.fetchone()
    return row


def scalar(cur, sql):
    row = qone(cur, sql)
    return row[0] if row else None


def build_checks(cur):
    checks: list[Check] = []

    def add(section, name, ok, expected, actual):
        checks.append(Check(section, name, bool(ok), str(expected), str(actual)))

    # ---------- 源库 ----------
    orders = scalar(cur, "SELECT COUNT(*) FROM demo_db.ods_orders")
    items = scalar(cur, "SELECT COUNT(*) FROM demo_db.ods_order_items")
    add("源库", "ods_orders 行数", orders == 100000, fmt_int(100000), fmt_int(orders))
    add("源库", "ods_order_items 行数", items == 200008, fmt_int(200008), fmt_int(items))

    cur.execute("""
        SELECT COUNT(*) AS item_rows,
               COUNT(DISTINCT o.order_id) AS order_cnt,
               ROUND(SUM(i.quantity * i.unit_price), 2) AS gmv,
               COUNT(DISTINCT o.order_date) AS days
        FROM demo_db.ods_orders o
        JOIN demo_db.ods_order_items i ON o.order_id = i.order_id
        WHERE o.order_status = 'paid'
    """)
    row = cur.fetchone()
    source_rows, source_orders, source_gmv, source_days = row
    add("源库", "paid 明细行数", source_rows == 120322, fmt_int(120322), fmt_int(source_rows))
    add("源库", "paid 订单数", source_orders == 60200, fmt_int(60200), fmt_int(source_orders))
    add("源库", "paid GMV", abs(as_decimal(source_gmv) - EXPECTED_GMV) <= TOLERANCE,
        fmt_money(EXPECTED_GMV), fmt_money(source_gmv))
    add("源库", "paid 日期数", source_days == 90, "90", fmt_int(source_days))

    # 源表事件时间（确定性日内时间回填）：90 天、0 空值、0 错日
    cur.execute("""
        SELECT COUNT(DISTINCT DATE(event_time)),
               COALESCE(SUM(event_time IS NULL), 0),
               COALESCE(SUM(DATE(event_time) <> order_date), 0)
        FROM demo_db.ods_orders
    """)
    src_et_days, src_et_null, src_et_bad = cur.fetchone()
    add("源库", "event_time 天数", src_et_days == 90, "90", fmt_int(src_et_days))
    add("源库", "event_time 空值/错日行数", src_et_null == 0 and src_et_bad == 0,
        "0 / 0", f"{fmt_int(src_et_null)} / {fmt_int(src_et_bad)}")

    # ---------- 实时 DWD ----------
    cur.execute("""
        SELECT COUNT(*), COUNT(DISTINCT order_id, item_id), COUNT(DISTINCT order_id),
               ROUND(SUM(amount), 2), COUNT(DISTINCT order_date)
        FROM rt_dw.dwd_order_detail
    """)
    row = cur.fetchone()
    dwd_rows, dwd_keys, dwd_orders, dwd_gmv, dwd_days = row
    add("DWD", "明细行数", dwd_rows == 120322, fmt_int(120322), fmt_int(dwd_rows))
    add("DWD", "主键去重行数", dwd_keys == 120322, fmt_int(120322), fmt_int(dwd_keys))
    add("DWD", "订单数", dwd_orders == 60200, fmt_int(60200), fmt_int(dwd_orders))
    add("DWD", "GMV 合计", abs(as_decimal(dwd_gmv) - EXPECTED_GMV) <= TOLERANCE,
        fmt_money(EXPECTED_GMV), fmt_money(dwd_gmv))
    add("DWD", "日期数", dwd_days == 90, "90", fmt_int(dwd_days))

    # 事件时间与 DWD 维表字段（event_time 来自源表补充的确定性日内时间；维表来自 Kafka dim_*_cdc）
    cur.execute("""
        SELECT SUM(event_time IS NULL),
               SUM(DATE(event_time) <> order_date),
               SUM(category IS NULL OR region_name IS NULL OR age_group IS NULL)
        FROM rt_dw.dwd_order_detail
    """)
    et_null, et_bad, dims_null = cur.fetchone()
    add("DWD", "event_time 空值行数", et_null == 0, "0", fmt_int(et_null))
    add("DWD", "event_time 与 order_date 不一致行数", et_bad == 0, "0", fmt_int(et_bad))
    add("DWD", "维表字段空值行数", dims_null == 0, "0", fmt_int(dims_null))

    # ---------- 实时 ADS ----------
    cur.execute("SELECT COUNT(*), COUNT(DISTINCT dt), ROUND(SUM(gmv), 2) FROM rt_dw.ads_daily_gmv")
    ads_rows, ads_days, ads_gmv = cur.fetchone()
    add("ADS", "日 GMV 行数", ads_rows == 90, "90", fmt_int(ads_rows))
    add("ADS", "日期数", ads_days == 90, "90", fmt_int(ads_days))
    add("ADS", "GMV 合计", abs(as_decimal(ads_gmv) - EXPECTED_GMV) <= TOLERANCE,
        fmt_money(EXPECTED_GMV), fmt_money(ads_gmv))

    # DWD 按日 vs ADS：日期集合必须一一对应，逐日金额差 <= 0.01
    dwd_only = scalar(cur, "SELECT COUNT(*) FROM (SELECT order_date AS dt FROM rt_dw.dwd_order_detail "
                           "GROUP BY order_date) d LEFT JOIN rt_dw.ads_daily_gmv a ON d.dt = a.dt "
                           "WHERE a.dt IS NULL")
    ads_only = scalar(cur, "SELECT COUNT(*) FROM rt_dw.ads_daily_gmv a "
                           "LEFT JOIN (SELECT order_date AS dt FROM rt_dw.dwd_order_detail GROUP BY order_date) d "
                           "ON a.dt = d.dt WHERE d.dt IS NULL")
    ads_gmv_diff = scalar(cur, "SELECT COUNT(*) FROM (SELECT order_date AS dt, ROUND(SUM(amount), 2) AS gmv "
                               "FROM rt_dw.dwd_order_detail GROUP BY order_date) d "
                               "JOIN rt_dw.ads_daily_gmv a ON d.dt = a.dt "
                               "WHERE ABS(d.gmv - a.gmv) > 0.01")
    add("DWD↔ADS", "DWD 日期都在 ADS 中", dwd_only == 0, "0", fmt_int(dwd_only))
    add("DWD↔ADS", "ADS 无 DWD 之外的日期", ads_only == 0, "0", fmt_int(ads_only))
    add("DWD↔ADS", "逐日 GMV 差异 ≤ 0.01", ads_gmv_diff == 0, "0", fmt_int(ads_gmv_diff))

    # ---------- 事件时间窗口 ----------
    cur.execute("SELECT COUNT(*), COUNT(DISTINCT dt), ROUND(SUM(gmv), 2) FROM rt_dw.dws_daily_gmv_window")
    win_rows, win_days, win_gmv = cur.fetchone()
    add("事件窗口", "窗口结果行数", win_rows == 90, "90", fmt_int(win_rows))
    add("事件窗口", "日期数", win_days == 90, "90", fmt_int(win_days))
    add("事件窗口", "GMV 合计", abs(as_decimal(win_gmv) - EXPECTED_GMV) <= TOLERANCE,
        fmt_money(EXPECTED_GMV), fmt_money(win_gmv))

    win_only = scalar(cur, "SELECT COUNT(*) FROM rt_dw.dws_daily_gmv_window w "
                           "LEFT JOIN rt_dw.ads_daily_gmv a ON w.dt = a.dt WHERE a.dt IS NULL")
    ads_only = scalar(cur, "SELECT COUNT(*) FROM rt_dw.ads_daily_gmv a "
                           "LEFT JOIN rt_dw.dws_daily_gmv_window w ON a.dt = w.dt WHERE w.dt IS NULL")
    win_gmv_diff = scalar(cur, "SELECT COUNT(*) FROM rt_dw.dws_daily_gmv_window w "
                               "JOIN rt_dw.ads_daily_gmv a ON w.dt = a.dt "
                               "WHERE ABS(w.gmv - a.gmv) > 0.01")
    add("窗口↔ADS", "窗口日期都在 ADS 中", win_only == 0, "0", fmt_int(win_only))
    add("窗口↔ADS", "ADS 无窗口之外的日期", ads_only == 0, "0", fmt_int(ads_only))
    add("窗口↔ADS", "逐日 GMV 差异 ≤ 0.01", win_gmv_diff == 0, "0", fmt_int(win_gmv_diff))

    # ---------- 维表 CDC ----------
    dim_specs = [
        ("ods_users", 20000,
         "CONCAT_WS('#', user_id, user_name, gender, age, region_id, reg_date)"),
        ("ods_products", 200,
         "CONCAT_WS('#', product_id, product_name, category, price)"),
        ("ods_region", 6, "CONCAT_WS('#', region_id, region_name)"),
    ]
    for table, expected_n, digest_expr in dim_specs:
        cur.execute(f"SELECT COUNT(*), COALESCE(SUM(CRC32({digest_expr})), 0) FROM demo_db.{table}")
        src_n, src_hash = cur.fetchone()
        cur.execute(f"SELECT COUNT(*), COALESCE(SUM(CRC32({digest_expr})), 0) FROM rt_dw.{table}")
        dst_n, dst_hash = cur.fetchone()
        add("维表", f"{table} 源/目标行数", src_n == expected_n and dst_n == expected_n,
            f"{fmt_int(expected_n)} / {fmt_int(expected_n)}",
            f"{fmt_int(src_n)} / {fmt_int(dst_n)}")
        add("维表", f"{table} 内容指纹一致", src_hash == dst_hash,
            str(src_hash), str(dst_hash))

    return checks


def main():
    args = parse_args()
    print("=" * 74)
    print("实时链路质量门（源库 → DWD → ADS → 事件窗口 → 维表 CDC）")
    print(f"MySQL: {args.user}@{args.host}:{args.port}")
    print("=" * 74)
    try:
        conn = pymysql.connect(
            host=args.host, port=args.port, user=args.user, password=args.password,
            charset="utf8mb4", connect_timeout=5, read_timeout=60, autocommit=True,
            cursorclass=pymysql.cursors.Cursor,
        )
    except Exception as exc:
        print(f"[ERROR] 连接 MySQL 失败：{type(exc).__name__}: {exc}")
        return 2

    try:
        with conn.cursor() as cur:
            checks = build_checks(cur)
    except Exception as exc:
        print(f"[ERROR] 查询 MySQL 失败：{type(exc).__name__}: {exc}")
        return 2
    finally:
        conn.close()

    current_section = None
    for c in checks:
        if c.section != current_section:
            current_section = c.section
            print(f"\n--- {current_section} ---")
        mark = "PASS" if c.ok else "FAIL"
        print(f"[{mark}] {c.name}：期望 {c.expected}；实际 {c.actual}")

    passed = sum(1 for c in checks if c.ok)
    total = len(checks)
    print("\n" + "=" * 74)
    if passed == total:
        print(f"结论：PASS（{passed}/{total} 项通过）")
        return 0
    print(f"结论：FAIL（{passed}/{total} 项通过；{total - passed} 项未通过）")
    return 1


if __name__ == "__main__":
    sys.exit(main())
