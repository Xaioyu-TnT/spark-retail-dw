"""执行 SQL，带防护栏。

模型生成的 SQL 不可信：语法可能错、可能返回海量行、可能跑出空结果。
这一层负责兜住，不让一句坏 SQL 把程序带崩或刷屏。
"""
import re
import time

MAX_ROWS = 100

# 只允许单条只读查询；不信任模型生成的 SQL
_ALLOWED_PREFIX = re.compile(r"^\s*(SELECT|WITH)\b", re.I)
_FORBIDDEN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|"
    r"COPY|PRAGMA|CALL|EXPORT|IMPORT|INSTALL|LOAD|SET|RESET|USE|GRANT|REVOKE|"
    r"VACUUM|CHECKPOINT|BEGIN|COMMIT|ROLLBACK)\b",
    re.I,
)
# 文件读取/扫描类函数：DuckDB 的 read_*、*_scan、parquet_* 都拒绝；
# 另拦掉会执行动态 SQL 的 query / query_table 等，避免绕过字符串扫描。
_FILE_FUNCS = re.compile(
    r"\b(read_[a-z0-9_]+|[a-z0-9_]+_scan|parquet_[a-z0-9_]+|glob|st_read|add_parquet_key)\b",
    re.I,
)
_DYNAMIC_FUNCS = re.compile(
    r"\b(query|query_table|json_execute_serialized_sql|json_deserialize_sql)\b",
    re.I,
)


def _strip_literals_and_comments(sql: str) -> str:
    """去掉单引号字符串字面量 / 注释；双引号标识符保留，防止用 "read_parquet" 伪装函数名。"""
    out = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c == "'":
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(" ")
            continue
        if c == "-" and i + 1 < n and sql[i + 1] == "-":
            while i < n and sql[i] not in "\r\n":
                i += 1
            out.append(" ")
            continue
        if c == "/" and i + 1 < n and sql[i + 1] == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i += 2
            out.append(" ")
            continue
        out.append(c)
        i += 1
    return "".join(out)


def check_sql(sql: str):
    """安全检查；返回错误信息，通过则返回 None。"""
    s = _strip_literals_and_comments(sql).strip()
    if not s:
        return "SQL 为空"
    if s.endswith(";"):
        s = s[:-1].rstrip()
    if ";" in s:
        return "只允许单条 SQL 语句"
    if not _ALLOWED_PREFIX.match(s):
        return "只允许 SELECT（或 WITH ... SELECT）查询"
    m = _FORBIDDEN.search(s)
    if m:
        return f"不允许的 SQL 关键字：{m.group(0).upper()}"
    m = _FILE_FUNCS.search(s)
    if m:
        return f"不允许读取外部文件：{m.group(0)}"
    m = _DYNAMIC_FUNCS.search(s)
    if m:
        return f"不允许执行动态 SQL：{m.group(0)}"
    return None


def run(con, sql, max_rows=MAX_ROWS):
    """执行 SQL，返回 (ok, cols, rows, elapsed_ms, err)。永不抛异常。"""
    sql = sql.strip().rstrip(";")
    guard = check_sql(sql)
    if guard:
        return False, [], [], 0.0, guard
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
