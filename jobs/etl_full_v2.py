# -*- coding: utf-8 -*-
"""v2 全量构建：decimal 金额 + 年龄段维度，写入 warehouse_v2"""
from decimal import Decimal
from pyspark.sql import SparkSession, functions as F
import os
import time

from dim_utils import load_dims

RAW = "/home/data/bigdata/jobs/raw"
WH = "/home/data/bigdata/jobs/warehouse_v2"

spark = (SparkSession.builder.appName("star_dw_v2_full")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def rd(n):
    return spark.read.csv(f"{RAW}/{n}.csv", header=True, inferSchema=True)


t0 = time.time()
orders = rd("orders").withColumn("order_date", F.to_date("order_date"))
items = rd("order_items")
dims = load_dims(spark, RAW, WH, refresh=True)
users, products, regions = dims["users"], dims["products"], dims["region"]

orders.write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/ods_orders")
items.join(orders.select("order_id", "order_date"), "order_id") \
     .write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/ods_order_items")

dwd = (items.alias("i")
       .join(orders.alias("o"), "order_id")
       .join(products.alias("p"), "product_id")
       .join(users.alias("u"), "user_id")
       .join(regions.alias("r"), "region_id")
       .select("o.order_id", "i.item_id", "u.user_id", "p.product_id", "p.category",
               "r.region_name", "o.order_date", "o.order_status",
               "i.quantity", "i.unit_price", "u.age")
       .withColumn("amount", F.round(F.col("quantity") * F.col("unit_price"), 2).cast("decimal(12,2)"))
       .withColumn("age_group",
                   F.when(F.col("age") < 26, "18-25")
                    .when(F.col("age") < 36, "26-35")
                    .when(F.col("age") < 46, "36-45")
                    .otherwise("46+"))
       .filter(F.col("order_status") == "paid")
       .drop("age"))
print(f"[DWD] 行数 = {dwd.count()}")
dwd.write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/dwd_order_detail")

dws_cat = (dwd.groupBy("order_date", "category")
           .agg(F.countDistinct("order_id").alias("order_cnt"),
                F.sum("quantity").alias("qty"), F.sum("amount").alias("amount")))
dws_cat.write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/dws_category_day")

dws_age = (dwd.groupBy("order_date", "age_group")
           .agg(F.countDistinct("order_id").alias("order_cnt"), F.sum("amount").alias("amount")))
dws_age.write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/dws_age_day")

dws_user = (dwd.groupBy("order_date", "user_id")
            .agg(F.countDistinct("order_id").alias("order_cnt"), F.sum("amount").alias("amount")))
dws_user.write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/dws_user_day")

ads_daily = (dwd.groupBy("order_date")
             .agg(F.countDistinct("order_id").alias("order_cnt"),
                  F.countDistinct("user_id").alias("uv"),
                  F.sum("amount").alias("gmv")))
ads_daily.orderBy("order_date").show(3, False)
ads_daily.write.mode("overwrite").partitionBy("order_date").parquet(f"{WH}/ads_daily_gmv")

gmv_dwd = dwd.agg(F.sum("amount")).collect()[0][0]
gmv_ads = ads_daily.agg(F.sum("gmv")).collect()[0][0]
expected_gmv = Decimal(os.environ.get("EXPECTED_GMV", "931323579.76"))
print(f"[核验] DWD GMV = {gmv_dwd}；ADS 日表 GMV = {gmv_ads}；差值 = {gmv_ads - gmv_dwd}")
if abs(gmv_ads - gmv_dwd) > Decimal("0.01"):
    raise SystemExit("GMV 核验失败：ADS 日表总额与 DWD 不一致")
if abs(gmv_dwd - expected_gmv) > Decimal("0.01"):
    raise SystemExit(f"GMV 核验失败：DWD {gmv_dwd} 与预期 {expected_gmv} 不一致")

ads_cat = dws_cat.groupBy("category").agg(F.sum("amount").alias("gmv"))
total = ads_cat.agg(F.sum("gmv")).collect()[0][0]
ads_cat = ads_cat.withColumn("ratio_pct", F.round(F.col("gmv") / F.lit(total) * 100, 2))
ads_cat.orderBy(F.desc("gmv")).show(truncate=False)
ads_cat.write.mode("overwrite").parquet(f"{WH}/ads_category_rank")

ads_age = dws_age.groupBy("age_group").agg(F.sum("amount").alias("gmv"),
                                           F.sum("order_cnt").alias("order_cnt"))
ads_age.orderBy("age_group").show(truncate=False)
ads_age.write.mode("overwrite").parquet(f"{WH}/ads_age_dist")

print(f"[完成] 全量构建耗时 {time.time() - t0:.1f} 秒")
spark.stop()
