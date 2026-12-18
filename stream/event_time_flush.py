#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""打印一条 0 元哨兵事件，用于关闭历史快照的最后一天窗口。

背景：dws_daily_gmv_window.sql 读取 DWD upsert topic `dwd_order_detail`，并用 95 天
watermark delay 容忍历史快照乱序。DWD 全部写完后，追加一条 event_time = 2026-07-15 的
0 元哨兵：
    watermark = 2026-07-15 - 95 天 ≈ 2026-04-11
    3 月 31 日窗口的 end（2026-04-01）已越过，窗口全部输出。
哨兵本身落在 2026-07-15 窗口，SQL 里按 dt < 2026-04-01 过滤掉；
主 DWS 作业也过滤 order_id > 0，避免把哨兵算进 ADS。

用法（输出 key|value 一行，再 pipe 给 Kafka console producer）：
    ~/sparkenv/bin/python stream/event_time_flush.py
"""
import json

SENTINEL_KEY = {"order_id": -1, "item_id": -1}
SENTINEL_VALUE = {
    "order_id": -1,
    "item_id": -1,
    "user_id": 0,
    "product_id": 0,
    "category": "",
    "region_name": "",
    "order_status": "paid",
    "quantity": 0,
    "unit_price": 0.0,
    "amount": 0.0,
    "age_group": "",
    "order_date": "2026-07-15",
    "event_time": "2026-07-15 00:00:00",
}

if __name__ == "__main__":
    print(json.dumps(SENTINEL_KEY, ensure_ascii=False) + "|" + json.dumps(SENTINEL_VALUE, ensure_ascii=False))
