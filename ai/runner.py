"""执行 SQL，带防护栏。

模型生成的 SQL 不可信：语法可能错、可能返回海量行、可能跑出空结果。
这一层负责兜住，不让一句坏 SQL 把程序带崩或刷屏。
"""
import time

MAX_ROWS = 100


def run(con, sql, max_rows=MAX_ROWS):
    """执行 SQL，返回 (ok, cols, rows, elapsed_ms, err)。永不抛异常。"""
    sql = sql.strip().rstrip(";")
    t0 = time.time()
    try:
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = cur.fetchmany(max_rows)
        return True, cols, rows, (time.time() - t0) * 1000, None
    except Exception as e:
        return False, [], [], (time.time() - t0) * 1000, f"{type(e).__name__}: {e}"


def fmt(v):
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:,.2f}"
    return str(v)


def show(result, max_rows=MAX_ROWS):
    ok, cols, rows, ms, err = result
    if not ok:
        print(f"[SQL 执行失败] {err}")
        print("  提示：检查字段名是否来自 schema、语法是否为 DuckDB 兼容")
        return
    if not rows:
        print("[0 行] 查询跑通了但没有数据——检查时间范围或过滤条件")
        return
    print(" | ".join(cols))
    print("-" * 62)
    for r in rows:
        print(" | ".join(fmt(v) for v in r))
    print("-" * 62)
    tail = f"（仅显示前 {max_rows} 行）" if len(rows) >= max_rows else ""
    print(f"{len(rows)} 行{tail}  耗时 {ms:.0f} ms")
