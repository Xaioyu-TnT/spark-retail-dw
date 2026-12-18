"""接口自动化：POST /ask 的正常、空结果、坏 SQL、越权（DDL/DML）等场景。"""
import json
import pathlib

import pytest

from check import check as check_result
from db import TABLES, connect
from router import detect_source
from runner import check_sql

CASES = json.loads(
    (pathlib.Path(__file__).parent / "data" / "cases.json").read_text(encoding="utf-8")
)


@pytest.mark.parametrize("case", CASES, ids=[c["id"] for c in CASES])
def test_ask_cases(case, client, fake_llm):
    fake_llm(case["sql"])
    r = client.post(
        "/ask", json={"question": case["question"], "source": case["source"]}
    )
    expect = case["expect"]
    assert r.status_code == expect["status"], r.text
    body = r.json()

    if "source" in expect:
        assert body["source"] == expect["source"]
    if "ok" in expect:
        assert body["ok"] is expect["ok"]
    if "rows" in expect:
        assert len(body.get("rows", [])) == expect["rows"]
    if "error_nonempty" in expect:
        assert bool(body.get("error")) is expect["error_nonempty"]
    if "error_contains" in expect:
        assert expect["error_contains"] in (body.get("error") or "")
    if "validation_ok" in expect:
        assert body.get("validation_ok") is expect["validation_ok"]
    if "validation_contains" in expect:
        assert any(expect["validation_contains"] in x for x in body.get("validation", []))


def test_compare_consistent(client, fake_llm):
    fake_llm(
        "SELECT category, SUM(amount) AS gmv "
        "FROM dwd_order_detail GROUP BY category ORDER BY category"
    )
    r = client.post(
        "/ask",
        json={"question": "各品类的 GMV 是多少", "source": "compare"},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["consistent"] is True
    assert body["offline"]["ok"] is True
    assert body["realtime"]["ok"] is True
    assert len(body["offline"]["rows"]) == 6
    # 浮点求和会有 1e-8 级噪声；金额保留 2 位后应一致
    off = [[r[0], round(float(r[1]), 2)] for r in body["offline"]["rows"]]
    rt = [[r[0], round(float(r[1]), 2)] for r in body["realtime"]["rows"]]
    assert off == rt


def test_auto_source_detection(client, fake_llm):
    fake_llm(
        "SELECT category, SUM(amount) AS gmv "
        "FROM dwd_order_detail GROUP BY category ORDER BY category"
    )
    r = client.post(
        "/ask",
        json={"question": "实时的各品类 GMV 是多少", "source": "auto"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["source"] == "realtime"


def test_request_validation(client):
    assert client.post("/ask", json={}).status_code == 422
    assert client.post("/ask", json={"question": "x", "source": "bad"}).status_code == 422
    assert client.post("/ask", json={"question": "   "}).status_code == 400
    assert client.get("/health").json() == {"status": "ok"}


def test_source_keywords():
    assert detect_source("实时的 GMV 是多少") == "realtime"
    assert detect_source("离线的 GMV 是多少") == "offline"
    assert detect_source("实时和离线的 GMV 对账") == "compare"
    assert detect_source("各品类 GMV") is None


def test_sql_guard_unit():
    assert check_sql("SELECT 1") is None
    assert check_sql("WITH t AS (SELECT 1) SELECT * FROM t") is None
    assert check_sql("SELECT 'DROP TABLE x'") is None  # 字符串里的关键字不算
    assert "只允许 SELECT" in check_sql("DROP TABLE x")
    assert "只允许单条" in check_sql("SELECT 1; DROP TABLE x")
    assert "外部文件" in check_sql("SELECT * FROM read_parquet('/etc/passwd')")
    assert "外部文件" in check_sql('SELECT * FROM "read_parquet"(\'/etc/passwd\')')  # 引号伪装
    assert "外部文件" in check_sql("SELECT * FROM read_ndjson('/etc/passwd')")
    assert "外部文件" in check_sql("SELECT * FROM parquet_metadata('/x.parquet')")
    assert "外部文件" in check_sql("SELECT * FROM sqlite_scan('/x.db', 't')")
    assert "动态 SQL" in check_sql("SELECT * FROM query('SELECT 1')")
    assert "动态 SQL" in check_sql('SELECT * FROM "query"(\'SELECT 1\')')
    assert check_sql("SELECT DATE_TRUNC('day', CURRENT_DATE)") is None

    # 5 条结果断言里的「唯一性」要真的生效：同一个分组键出现两次应报问题
    dup = check_result(
        "SELECT category, SUM(amount) AS gmv FROM dwd_order_detail GROUP BY category",
        ["category", "gmv"],
        [("电脑", 500000000.0), ("电脑", 431323579.76)],
    )
    assert any("唯一性" in x for x in dup)
    clean = check_result(
        "SELECT order_date, SUM(amount) AS gmv FROM dwd_order_detail GROUP BY order_date",
        ["order_date", "gmv"],
        [("2026-01-01", 931323579.76)],
    )
    assert clean == []


def test_schema_parity():
    con_off = connect("offline", verbose=False)
    con_rt = connect("realtime", verbose=False)
    for name, (_, expect) in TABLES.items():
        off_cols = con_off.execute(f"DESCRIBE {name}").fetchall()
        rt_cols = con_rt.execute(f"DESCRIBE {name}").fetchall()
        assert [c[0] for c in off_cols] == [c[0] for c in rt_cols], name
        assert con_off.execute(f"SELECT count(*) FROM {name}").fetchone()[0] == expect
        assert con_rt.execute(f"SELECT count(*) FROM {name}").fetchone()[0] == expect

    # 查询阶段应关闭 DuckDB 的外部文件访问（offline 只放行 warehouse_star）
    for con in (con_off, con_rt):
        ext = str(con.execute("SELECT current_setting('enable_external_access')").fetchone()[0]).lower()
        assert ext == "false"
        with pytest.raises(Exception):
            con.execute("SELECT * FROM read_parquet('/etc/hosts')")
