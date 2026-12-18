import glob
import duckdb

con = duckdb.connect()
b = "/home/data/bigdata/jobs/warehouse_v2/ods_orders"
dirs = glob.glob(f"{b}/order_date=*")
print("分区数(应=90):", len(dirs))
print("总行数(应=100000):", con.execute(f"select count(*) from read_parquet('{b}/**/*.parquet')").fetchone()[0])
print("4 月分区数(应=0):", len(glob.glob(f"{b}/order_date=2026-04-*")))
