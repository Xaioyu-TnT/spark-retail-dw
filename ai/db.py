"""DuckDB 连接与视图定义。

支持两个数据源，且**表名/字段名完全一致**，因此同一条 SQL 可以分别在两边执行：
- offline：warehouse_star 的 parquet（现有离线数仓）
- realtime：MySQL 的实时数仓（demo_db 的 ODS 源表 + rt_dw 的 Flink 实时结果 + CDC 维表）

所有查询都从这里拿连接，避免每个脚本各写一遍路径。
"""
import os

import duckdb

BASE = "/home/data/bigdata/jobs/warehouse_star"

# 表 -> (离线 parquet 路径, 期望行数)。realtime 的期望行数相同，用来证明两边一致。
TABLES = {
    "ods_orders":       (f"{BASE}/ods_orders/*.parquet",         100000),
    "ods_order_items":  (f"{BASE}/ods_order_items/*.parquet",    200008),
    "ods_users":        (f"{BASE}/ods_users/*.parquet",           20000),
    "ods_products":     (f"{BASE}/ods_products/*.parquet",          200),
    "ods_region":       (f"{BASE}/ods_region/*.parquet",              6),
    "dwd_order_detail": (f"{BASE}/dwd_order_detail/**/*.parquet", 120322),
}

def _parquet_view(con, name):
    path, _ = TABLES[name]
    con.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{path}')")


def _lock_external_access(con, allow_dir=None):
    """查询阶段锁定 DuckDB 的文件系统访问。

    - offline：只允许读 warehouse_star 目录，其他文件仍被拒绝；
    - realtime：只用已 ATTACH 的 MySQL，外部文件访问全部关闭；
    - 旧版 DuckDB 不支持这些 setting 时保持原状，避免破坏可用性。
    """
    if allow_dir:
        try:
            con.execute(f"SET allowed_directories = ['{allow_dir}']")
        except duckdb.Error:
            return False
    try:
        con.execute("SET enable_external_access = false")
    except duckdb.Error:
        return False
    return True


def _connect_offline(con):
    for name in TABLES:
        _parquet_view(con, name)
    _lock_external_access(con, allow_dir=BASE)


def _connect_realtime(con):
    """MySQL 实时层视图。

    维度表（用户/商品/地区）由 Flink CDC 从 demo_db 同步到 rt_dw.ods_*；
    ODS 订单/明细用 MySQL 源库 demo_db；DWD 明细用 Flink 实时落库的 rt_dw.dwd_order_detail。
    """
    try:
        con.execute("LOAD mysql")
    except Exception:
        con.execute("INSTALL mysql")
        con.execute("LOAD mysql")

    host = os.getenv("MYSQL_HOST", "localhost")
    port = os.getenv("MYSQL_PORT", "3306")
    user = os.getenv("MYSQL_USER", "cdc")
    password = os.getenv("MYSQL_PASSWORD", "123456")

    for db, alias in (("demo_db", "src"), ("rt_dw", "rt")):
        dsn = f"host={host} port={port} user={user} password={password} database={db}"
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE mysql)")

    con.execute("""
        CREATE OR REPLACE VIEW ods_users AS
        SELECT user_id, user_name, gender, age, region_id, reg_date
        FROM rt.ods_users
    """)
    con.execute("""
        CREATE OR REPLACE VIEW ods_products AS
        SELECT product_id, product_name, category, price
        FROM rt.ods_products
    """)
    con.execute("""
        CREATE OR REPLACE VIEW ods_region AS
        SELECT region_id, region_name
        FROM rt.ods_region
    """)
    con.execute("""
        CREATE OR REPLACE VIEW ods_orders AS
        SELECT order_id, user_id, order_date, order_status
        FROM src.ods_orders
    """)
    con.execute("""
        CREATE OR REPLACE VIEW ods_order_items AS
        SELECT item_id, order_id, product_id, quantity, unit_price
        FROM src.ods_order_items
    """)
    con.execute("""
        CREATE OR REPLACE VIEW dwd_order_detail AS
        SELECT d.order_id, d.item_id, d.user_id, d.product_id,
               p.category, r.region_name, 'paid' AS order_status,
               d.quantity, d.unit_price, d.amount,
               CAST(d.order_date AS DATE) AS order_date
        FROM rt.dwd_order_detail d
        JOIN ods_users u ON d.user_id = u.user_id
        JOIN ods_region r ON u.region_id = r.region_id
        JOIN ods_products p ON d.product_id = p.product_id
    """)
    _lock_external_access(con)


def connect(source="offline", verbose=True):
    """source: 'offline' | 'realtime'。两个连接的表名完全一致。"""
    if source not in ("offline", "realtime"):
        raise ValueError(f"unknown source: {source}")

    con = duckdb.connect()
    if source == "offline":
        _connect_offline(con)
    else:
        _connect_realtime(con)

    if verbose:
        for name, (_, expect) in TABLES.items():
            n = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
            flag = "OK  " if n == expect else "!!  "
            print(f"{flag}{name:<20} {n:>8}   (期望 {expect})")
    return con


if __name__ == "__main__":
    con = connect()
    print("\n离线视图建好，可以开始写 SQL 了。")
