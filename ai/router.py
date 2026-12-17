"""按问题路由到相关的表，而不是把全部 schema 塞进 prompt。

规模小（6 张表）+ 字段名即关键词 → 关键词路由比向量检索更准也更可解释。
"""

TABLE_KEYS = {
    "dwd_order_detail": ["gmv", "销售额", "金额", "品类", "地区", "客单价", "月份", "增长"],
    "ods_orders":       ["订单数", "订单", "下单", "复购", "首单"],
    "ods_order_items":  ["销量", "件数", "数量", "明细", "商品"],
    "ods_users":        ["用户", "年龄", "性别", "注册", "复购"],
    "ods_products":     ["商品名", "品类", "单价", "价格"],
    "ods_region":       ["地区", "区域", "省份"],
}

ALWAYS_WITH_GMV = "dwd_order_detail"
GMV_WORDS = ["gmv", "销售额", "金额", "客单价", "收入"]


def route(question: str) -> list[str]:
    q = question.lower()
    tables = [t for t, keys in TABLE_KEYS.items() if any(k in q for k in keys)]

    # 只要问到钱，必须带上唯一已过滤 paid 且含 amount 的表
    if any(w in q for w in GMV_WORDS) and ALWAYS_WITH_GMV not in tables:
        tables.append(ALWAYS_WITH_GMV)

    # 明细表不含 order_status，必须配订单表才能过滤 paid
    if "ods_order_items" in tables and "ods_orders" not in tables:
        tables.append("ods_orders")

    # 问“商品”要名称 → 配商品维表
    if "商品" in q and "ods_products" not in tables and "dwd_order_detail" not in tables:
        tables.append("ods_products")

    if not tables:
        tables = list(TABLE_KEYS)
    return tables


COMPARE_WORDS = ["对账", "流批", "两边", "比对"]
REALTIME_WORDS = ["实时", "cdc", "kafka", "flink"]
OFFLINE_WORDS = ["离线"]


def detect_source(question: str):
    """从问题里识别数据源：compare / realtime / offline；没有关键词返回 None（由调用方默认 offline）。"""
    q = question.lower()
    has_realtime = any(w in q for w in REALTIME_WORDS)
    has_offline = any(w in q for w in OFFLINE_WORDS)
    if (has_realtime and has_offline) or any(w in q for w in COMPARE_WORDS):
        return "compare"
    if has_realtime:
        return "realtime"
    if has_offline:
        return "offline"
    return None
