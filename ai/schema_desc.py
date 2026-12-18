"""把 6 张表的 schema 拼成给大模型看的文本。

模型不知道 ods_orders 是什么，所以每张表都要一句业务说明。
这份文本会原样塞进 prompt，是生成 SQL 质量的决定因素。
"""
from db import connect

# 表名 -> 业务说明（人工写，不能自动生成）
TABLE_DESC = {
    "ods_orders": "订单主表，一行一个订单。order_status 取值 paid / cancel / refund",
    "ods_order_items": "订单明细，一行 = 一个订单里的一个商品。金额 = quantity * unit_price",
    "ods_users": "用户维表，一人一行，age 用于年龄段分布，region_id 关联地区",
    "ods_products": "商品维表，一商品一行，category 为品类（共 6 类）",
    "ods_region": "地区维表，6 行，region_id 关联",
    "dwd_order_detail": "DWD 明细宽表，已 join 好订单/明细/商品/用户/地区；"
                        "含 category、region_name、age_group、amount（= quantity*unit_price）；只含 paid 订单",
}

# 全局口径，模型必须知道
RULES = """
业务口径：
1. GMV = SUM(quantity * unit_price)，且只统计 order_status = 'paid' 的订单。
   若用 dwd_order_detail，它已过滤 paid 且已有 amount 列，直接 SUM(amount) 即可。
2. 订单数用 COUNT(DISTINCT order_id)，不能用 COUNT(*)，因为明细表是多行一单。
3. 用户数用 COUNT(DISTINCT user_id)。
4. 品类共 6 个，地区共 6 个，年龄段分 18-25 / 26-35 / 36-45 / 46+ 四段。
5. 只写单条 SELECT 查询，不要写 DDL/DML。
6. 只使用上面列出的表；不要调用 read_parquet/read_csv 等外部读取函数，不要写 PRAGMA/ATTACH/COPY。
""".strip()


def describe(con, tables=None) -> str:
    names = tables or list(TABLE_DESC)
    parts = ["## 可用的表\n"]
    for name in names:
        n = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
        cols = con.execute(f"DESCRIBE SELECT * FROM {name}").fetchall()
        col_txt = ", ".join(f"{c[0]} {c[1]}" for c in cols)
        parts.append(f"### {name}（{n:,} 行）")
        parts.append(f"说明：{TABLE_DESC[name]}")
        parts.append(f"字段：{col_txt}\n")
    d0, d1 = con.execute("SELECT min(order_date), max(order_date) FROM ods_orders").fetchone()
    a0, a1 = con.execute("SELECT min(age), max(age) FROM ods_users").fetchone()
    parts.append(f"数据范围：order_date 从 {d0} 到 {d1}（共 90 天）；用户 age 在 {a0}~{a1} 之间。\n")
    parts.append(RULES)
    return "\n".join(parts)


if __name__ == "__main__":
    con = connect(verbose=False)
    text = describe(con)
    open("schema.txt", "w", encoding="utf-8").write(text)
    print(text)
    print(f"\n[已写入 schema.txt，共 {len(text)} 字符]")
