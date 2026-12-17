"""生成事件时间窗口的回放数据：把 DWD 明细按 order_date 排序写成 JSONL。

用途：MySQL 源表只有 order_date（日期），没有日内事件时间；为了让 Flink 的
WATERMARK / TUMBLE 能按事件时间正确前进，需要先构造一个按事件时间排序的
回放 topic。本脚本只负责生成文件，生产到 Kafka 用 README 里的 console producer
命令（避免重复提交造成重复事件）。

运行环境：~/sparkenv/bin/python（pymysql 已安装）
用法：python stream/window_replay.py --out /tmp/dwd_window_replay.jsonl
"""
import argparse
import json
import os

import pymysql

# 最后一条 2026-04-01 的 0 元哨兵事件：推进 watermark，关闭 3 月 31 日的窗口；
# Flink 作业在窗口输出后过滤掉 4 月 1 日的窗口，不会进入最终结果。
SENTINEL = {"order_id": -1, "item_id": -1, "order_date": "2026-04-01", "amount": 0.0}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="/tmp/dwd_window_replay.jsonl")
    args = parser.parse_args()

    con = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", "123456"),
        database="rt_dw",
        charset="utf8mb4",
    )
    try:
        with con.cursor() as cur:
            cur.execute(
                "SELECT order_id, item_id, order_date, amount "
                "FROM dwd_order_detail "
                "ORDER BY order_date, order_id, item_id"
            )
            rows = cur.fetchall()
    finally:
        con.close()

    total = sum(float(r[3] or 0) for r in rows)
    with open(args.out, "w", encoding="utf-8") as f:
        for order_id, item_id, order_date, amount in rows:
            rec = {
                "order_id": int(order_id),
                "item_id": int(item_id),
                "order_date": order_date.isoformat() if hasattr(order_date, "isoformat") else str(order_date),
                "amount": float(amount or 0),
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.write(json.dumps(SENTINEL, ensure_ascii=False) + "\n")

    print(f"rows={len(rows)}  total_gmv={total:.2f}  sentinel=1  out={args.out}")
    print("期望：rows=120322, total_gmv=931323579.76")


if __name__ == "__main__":
    main()
