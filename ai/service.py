"""统一取数服务：离线 / 实时 / 对比。

同一套表名和字段名在 offline 与 realtime 两个连接里都存在，所以 compare 模式可以
让 LLM 只生成一次 SQL，然后在两个连接上各跑一次并比对结果。
"""
import datetime
from decimal import Decimal

import llm
from check import check
from db import connect
from router import detect_source, route
from runner import run
from schema_desc import describe


def _jsonable(v):
    if isinstance(v, (datetime.date, datetime.datetime)):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def _json_rows(rows):
    return [[_jsonable(v) for v in row] for row in rows]


def _side(sql, result):
    ok, cols, rows, ms, err = result
    issues = check(sql, cols, rows) if ok else []
    return {
        "ok": ok,
        "columns": cols,
        "rows": _json_rows(rows),
        "elapsed_ms": round(ms, 2),
        "error": err,
        "validation": issues,
        "validation_ok": ok and not issues,
    }


def _canon(v):
    if isinstance(v, (datetime.date, datetime.datetime)):
        return v.isoformat()
    if isinstance(v, Decimal):
        return round(float(v), 6)
    if isinstance(v, float):
        return round(v, 6)
    return v


def same_result(a, b):
    """比较两个 _side 结果的列和行；浮点允许 1e-6 误差，忽略行顺序。"""
    if not (a["ok"] and b["ok"]):
        return False
    if [c.lower() for c in a["columns"]] != [c.lower() for c in b["columns"]]:
        return False
    ra = sorted((tuple(_canon(v) for v in row) for row in a["rows"]), key=repr)
    rb = sorted((tuple(_canon(v) for v in row) for row in b["rows"]), key=repr)
    if len(ra) != len(rb):
        return False
    for row_a, row_b in zip(ra, rb):
        for x, y in zip(row_a, row_b):
            if isinstance(x, float) or isinstance(y, float):
                try:
                    if abs(float(x) - float(y)) > 1e-6:
                        return False
                except (TypeError, ValueError):
                    if x != y:
                        return False
            elif x != y:
                return False
    return True


def _analyze(question, con, tables, analyze_func):
    schema = describe(con, tables)
    if analyze_func is None:
        analyze_func = llm.analyze
    res = analyze_func(schema, question) or {}
    return res, len(schema)


def ask(question, source="auto", analyze_func=None):
    """执行取数。source: auto / offline / realtime / compare。"""
    if not question or not question.strip():
        raise ValueError("question 不能为空")
    question = question.strip()
    if source not in ("auto", "offline", "realtime", "compare"):
        raise ValueError(f"source 必须是 auto/offline/realtime/compare，收到 {source}")
    if source == "auto":
        source = detect_source(question) or "offline"

    tables = route(question)

    if source == "compare":
        con_off = connect("offline", verbose=False)
        con_rt = connect("realtime", verbose=False)
        res, prompt_len = _analyze(question, con_off, tables, analyze_func)
        sql = res.get("sql", "")
        off = _side(sql, run(con_off, sql))
        rt = _side(sql, run(con_rt, sql))
        return {
            "question": question,
            "source": "compare",
            "routed_tables": tables,
            "prompt_chars": prompt_len,
            "assumption": res.get("assumption", ""),
            "sql": sql,
            "offline": off,
            "realtime": rt,
            "consistent": same_result(off, rt),
        }

    con = connect(source, verbose=False)
    res, prompt_len = _analyze(question, con, tables, analyze_func)
    sql = res.get("sql", "")
    side = _side(sql, run(con, sql))
    return {
        "question": question,
        "source": source,
        "routed_tables": tables,
        "prompt_chars": prompt_len,
        "assumption": res.get("assumption", ""),
        "sql": sql,
        **side,
    }
