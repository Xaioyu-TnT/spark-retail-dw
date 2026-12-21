# -*- coding: utf-8 -*-
"""校验 v2 仓库：分区数、增量覆盖范围、金额格式、DWD/ADS GMV 总额"""
from pyspark.sql import SparkSession, functions as F

WH = "/home/data/bigdata/jobs/warehouse_v2"
s = SparkSession.builder.appName("chk_v2").getOrCreate()
s.sparkContext.setLogLevel("ERROR")

d = s.read.parquet(f"{WH}/ads_daily_gmv")
print("ads_daily_gmv 行数 =", d.count())
print("日期范围 =", d.agg({"order_date": "min"}).collect()[0][0], "~", d.agg({"order_date": "max"}).collect()[0][0])
print("\n2026-01-15 当天：")
d.filter(d.order_date == "2026-01-15").show(truncate=False)

dw = s.read.parquet(f"{WH}/dwd_order_detail")
print("dwd_order_detail 行数 =", dw.count())
print("schema(amount) =", dict(dw.dtypes)["amount"])
print("schema(age_group) =", dict(dw.dtypes)["age_group"])

gmv_dwd = dw.agg(F.sum("amount")).collect()[0][0]
gmv_ads = d.agg(F.sum("gmv")).collect()[0][0]
print("GMV DWD =", gmv_dwd, "；GMV ADS 日表 =", gmv_ads, "；差 =", gmv_ads - gmv_dwd)
if abs(gmv_ads - gmv_dwd) > 0.01:
    raise SystemExit("GMV 不一致")
s.stop()
