import duckdb
con = duckdb.connect()
b = "/home/data/bigdata/jobs/warehouse_star/ods_orders"
print("顶层(应=100000):", con.execute(f"select count(*) from read_parquet('{b}/*.parquet')").fetchone()[0])
print("分区(应=1102):  ", con.execute(f"select count(*) from read_parquet('{b}/order_date=2026-01-15/*.parquet')").fetchone()[0])
print("合计(应=101102):", con.execute(f"select count(*) from read_parquet('{b}/**/*.parquet')").fetchone()[0])
