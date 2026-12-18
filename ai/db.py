"""DuckDB 连接与视图定义。

支持两个数据源，且**表名/字段名完全一致**，因此同一条 SQL 可以分别在两边执行：
- offline：warehouse_v2 的 parquet（当前离线数仓；ODS 事实表按日分区，DWD 含维表字段与 age_group）
- realtime：MySQL 的实时数仓（demo_db 的 ODS 源表 + rt_dw 的 Flink 实时 DWD/ADS + CDC 维表）

所有查询都从这里拿连接，避免每个脚本各写一遍路径。
"""
import os

import duckdb

BASE = "/home/data/bigdata/jobs/warehouse_v2"

# 表 -> (离线 parquet 路径, 期望行数)。realtime 的期望行数相同，用来证明两边一致。
TABLES = {
    "ods_orders":       (f"{BASE}/ods_orders/**/*.parquet",      100000),
    "ods_order_items":  (f"{BASE}/ods_order_items/**/*.parquet", 200008),
    "ods_users":        (f"{BASE}/ods_users/*.parquet",           20000),
    "ods_products":     (f"{BASE}/ods_products/*.parquet",          200),
    "ods_region":       (f"{BASE}/ods_region/*.parquet",              6),
    "dwd_order_detail": (f"{BASE}/dwd_order_detail/**/*.parquet", 120322),
}

# 离线 parquet 的列顺序/额外列随 ETL 版本不同（warehouse_v2 的 ods_order_items 多 order_date），
# 这里用显式列投影固定对外 schema，和 realtime 视图一一对应；DWD 另外隐去 event_time。
_OFFLINE_SELECT = {
    "ods_orders": "SELECT order_id, user_id, order_date, order_status FROM read_parquet('{path}')",
    "ods_order_items": "SELECT item_id, order_id, product_id, quantity, unit_price FROM read_parquet('{path}')",
    "ods_users": "SELECT user_id, user_name, gender, age, region_id, reg_date FROM read_parquet('{path}')",
    "ods_products": "SELECT product_id, product_name, category, price FROM read_parquet('{path}')",
    "ods_region": "SELECT region_id, region_name FROM read_parquet('{path}')",
    "dwd_order_detail": (
        "SELECT order_id, item_id, user_id, product_id, category, region_name, order_status, "
        "quantity, unit_price, amount, age_group, order_date FROM read_parquet('{path}')"
    ),
}


def _parquet_view(con, name):
    path, _ = TABLES[name]
    query = _OFFLINE_SELECT[name].format(path=path)
    con.execute(f"CREATE OR REPLACE VIEW {name} AS {query}")


def _lock_external_access(con, allow_dir=None):
    """查询阶段锁定 DuckDB 的文件系统访问。

    - offline：只允许读 warehouse_v2 目录，其他文件仍被拒绝；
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
    # DWD 已在 Flink 作业里通过 Kafka 维表流 regular join 补齐字段（category/region_name/age_group），
    # 实时视图直接对齐离线 warehouse_v2.dwd_order_detail 的 12 列，不再在 AI 层重复 join。
    con.execute("""
        CREATE OR REPLACE VIEW dwd_order_detail AS
        SELECT d.order_id, d.item_id, d.user_id, d.product_id,
               d.category, d.region_name, d.order_status,
               d.quantity, d.unit_price, d.amount, d.age_group,
               CAST(d.order_date AS DATE) AS order_date
        FROM rt.dwd_order_detail d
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
