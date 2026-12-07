"""评测集：每条都有确定的期望值（均已人工核对）。"""
CASES = [
    {"q": "各品类的 GMV 是多少",        "how": "sum",   "expect": 931323579.76, "tol": 1.0},
    {"q": "GMV 最高的品类是哪个",       "how": "first", "expect": "电脑"},
    {"q": "每个地区的订单数是多少",     "how": "sum",   "expect": 60200,        "tol": 0},
    {"q": "各年龄段有多少用户",         "how": "sum",   "expect": 20000,        "tol": 0},
    {"q": "2026 年 3 月的 GMV 是多少",  "how": "value", "expect": 319071745.64, "tol": 1.0},
    {"q": "品类一共有几个",             "how": "value", "expect": 6,            "tol": 0},
    {"q": "一共卖出多少件商品",         "how": "value", "expect": 240760,       "tol": 0},
    {"q": "哪个地区的客单价最高",       "how": "first", "expect": "华中"},
    {"q": "复购用户有多少",             "how": "value", "expect": 16042,        "tol": 0},
    {"q": "3 月最后一周的订单数是多少", "how": "value", "expect": 4711,         "tol": 0},
]