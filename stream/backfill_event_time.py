#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""为实时源表 demo_db.ods_orders 增加并回填 event_time。

背景：原源表只有 order_date（日期），不能表达一天内的真实事件时间。
本脚本为每条订单生成确定性的日内时间（同一天内 00:00:00~23:59:59）：
    event_time = TIMESTAMP(order_date, SEC_TO_TIME((order_id * 7919) % 86400))
同一条订单重复执行结果一致；order_date 不变，因此按天汇总仍应与离线一致。

用法（VM 上）：
    ~/sparkenv/bin/python stream/backfill_event_time.py
"""
from __future__ import annotations

import argparse
import os

import pymysql


def main() -> int:
    parser = argparse.ArgumentParser(description="为 demo_db.ods_orders 增加并回填 event_time")
    parser.add_argument("--host", default=os.getenv("MYSQL_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.getenv("MYSQL_PORT", "3306")))
    parser.add_argument("--user", default=os.getenv("MYSQL_USER", "root"))
    parser.add_argument("--password", default=os.getenv("MYSQL_PASSWORD", "123456"))
    args = parser.parse_args()

    con = pymysql.connect(
        host=args.host, port=args.port, user=args.user, password=args.password,
        database="demo_db", charset="utf8mb4", autocommit=True,
        cursorclass=pymysql.cursors.Cursor,
    )
    try:
        with con.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA='demo_db' AND TABLE_NAME='ods_orders' AND COLUMN_NAME='event_time'"
            )
            has_col = cur.fetchone()[0] == 1
            if not has_col:
                print("[1/3] add column event_time DATETIME(3) NULL")
                cur.execute(
                    "ALTER TABLE demo_db.ods_orders "
                    "ADD COLUMN event_time DATETIME(3) NULL AFTER order_date"
                )
            else:
                print("[1/3] event_time column already exists")

            print("[2/3] backfill event_time = order_date + ((order_id * 7919) % 86400) seconds")
            cur.execute(
                "UPDATE demo_db.ods_orders "
                "SET event_time = TIMESTAMP(order_date, SEC_TO_TIME(MOD(order_id * 7919, 86400)))"
            )
            cur.execute("ALTER TABLE demo_db.ods_orders MODIFY COLUMN event_time DATETIME(3) NOT NULL")

            cur.execute("SELECT COUNT(*), MIN(event_time), MAX(event_time) FROM demo_db.ods_orders")
            total, min_et, max_et = cur.fetchone()
            cur.execute(
                "SELECT COUNT(*) FROM demo_db.ods_orders "
                "WHERE event_time IS NULL OR DATE(event_time) <> order_date"
            )
            bad = cur.fetchone()[0]
            cur.execute("SELECT COUNT(DISTINCT DATE(event_time)) FROM demo_db.ods_orders")
            days = cur.fetchone()[0]
            print(f"[3/3] rows={total} days={days} min={min_et} max={max_et} bad_date_rows={bad}")
            if total != 100000 or bad != 0 or days != 90:
                print("FAIL: event_time backfill verification failed")
                return 1
    finally:
        con.close()
    print("OK: event_time backfilled")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
