"""DuckDB 连接与视图定义。

所有查询都从这里拿连接，避免每个脚本各写一遍路径。
表名 -> (parquet glob, 期望行数)；行数对不上会标 !! 。
"""
import duckdb

BASE = "/home/data/bigdata/jobs/warehouse_star"

TABLES = {
    "ods_orders":       (f"{BASE}/ods_orders/*.parquet",         100000),
    "ods_order_items":  (f"{BASE}/ods_order_items/*.parquet",    200008),
    "ods_users":        (f"{BASE}/ods_users/*.parquet",           20000),
    "ods_products":     (f"{BASE}/ods_products/*.parquet",          200),
    "ods_region":       (f"{BASE}/ods_region/*.parquet",              6),
    "dwd_order_detail": (f"{BASE}/dwd_order_detail/**/*.parquet", 120322),
}


def connect(verbose=True):
    con = duckdb.connect()
    for name, (glob, expect) in TABLES.items():
        con.execute(
            f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{glob}')"
        )
        if verbose:
            n = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
            flag = "OK  " if n == expect else "!!  "
            print(f"{flag}{name:<20} {n:>8}   (期望 {expect})")
    return con


if __name__ == "__main__":
    con = connect()
    print("\n视图建好，可以开始写 SQL 了。")
