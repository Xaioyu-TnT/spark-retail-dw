"""审计日志：字段完整性、状态码覆盖、Key 标签不泄露、脱敏与失败降级。"""
import datetime
import json

import pytest
from fastapi.testclient import TestClient

import app as app_module

SQL = (
    "SELECT category, SUM(amount) AS gmv "
    "FROM dwd_order_detail GROUP BY category ORDER BY category"
)
EMPTY_SQL = (
    "SELECT order_date, SUM(amount) AS gmv FROM dwd_order_detail "
    "WHERE order_date >= DATE '2030-01-01' GROUP BY order_date"
)
BODY = {"question": "各品类的 GMV 是多少", "source": "offline"}
BI_KEY = "bi-secret-key-0001"
OPS_KEY = "ops-secret-key-0002"
REQUIRED_FIELDS = {
    "request_id",
    "ts",
    "key_label",
    "question",
    "source",
    "resolved_source",
    "status_code",
    "elapsed_ms",
    "ok",
    "error",
    "validation",
    "validation_ok",
}


@pytest.fixture
def anon_client():
    return TestClient(app_module.app)


def _read_records(path):
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def test_audit_success_record_fields(anon_client, fake_llm, api_key, audit_file):
    fake_llm(SQL)
    body = {"question": "各品类的 GMV 是多少", "source": "auto"}
    r = anon_client.post("/ask", json=body, headers={"X-API-Key": api_key})
    assert r.status_code == 200, r.text

    request_id = r.headers.get("X-Request-ID")
    assert request_id and len(request_id) == 32

    records = _read_records(audit_file)
    assert len(records) == 1
    rec = records[0]
    assert REQUIRED_FIELDS <= set(rec)
    assert rec["request_id"] == request_id
    ts = datetime.datetime.fromisoformat(rec["ts"])
    assert ts.tzinfo is not None
    assert ts.utcoffset() == datetime.timedelta(0)
    assert rec["key_label"] == "default"
    assert rec["question"] == body["question"]
    assert rec["source"] == "auto"
    assert rec["resolved_source"] == "offline"
    assert rec["status_code"] == 200
    assert isinstance(rec["elapsed_ms"], (int, float)) and rec["elapsed_ms"] >= 0
    assert rec["ok"] is True
    assert rec["error"] is None
    assert rec["validation"] == []
    assert rec["validation_ok"] is True
    assert api_key not in audit_file.read_text(encoding="utf-8")


def test_audit_validation_summary(anon_client, fake_llm, api_key, audit_file):
    fake_llm(EMPTY_SQL)
    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": api_key})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["validation"] and body["validation_ok"] is False

    rec = _read_records(audit_file)[0]
    assert rec["ok"] is True
    assert rec["error"] is None
    assert rec["validation"] == body["validation"]
    assert rec["validation_ok"] is False
    assert any("完整性" in item for item in rec["validation"])


def test_audit_error_summary(anon_client, fake_llm, api_key, audit_file):
    fake_llm("SELECT FROM")
    r = anon_client.post(
        "/ask",
        json={"question": "坏 SQL", "source": "offline"},
        headers={"X-API-Key": api_key},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is False and body["error"]

    rec = _read_records(audit_file)[0]
    assert rec["status_code"] == 200
    assert rec["ok"] is False
    assert rec["error"]
    assert body["error"].startswith(rec["error"].rstrip("…"))
    assert rec["validation"] == []
    assert rec["validation_ok"] is False


def test_audit_401_missing_and_wrong_key(anon_client, fake_llm, api_key, audit_file):
    fake_llm(SQL)
    r1 = anon_client.post("/ask", json=BODY)
    r2 = anon_client.post("/ask", json=BODY, headers={"X-API-Key": "wrong-key-xyz"})
    assert r1.status_code == 401, r1.text
    assert r2.status_code == 401, r2.text

    records = _read_records(audit_file)
    assert len(records) == 2
    first, second = records
    assert first["key_label"] == "anonymous"
    assert second["key_label"] == "unknown"
    assert first["request_id"] == r1.headers["X-Request-ID"]
    assert second["request_id"] == r2.headers["X-Request-ID"]
    assert first["request_id"] != second["request_id"]
    for rec in records:
        assert rec["status_code"] == 401
        assert rec["ok"] is False
        assert "X-API-Key" in rec["error"]
        assert rec["question"] == BODY["question"]
        assert rec["source"] == "offline"
        assert rec["resolved_source"] is None
        assert rec["validation"] == []
        assert rec["validation_ok"] is None

    text = audit_file.read_text(encoding="utf-8")
    assert api_key not in text
    assert "wrong-key-xyz" not in text


def test_audit_429_rate_limited(anon_client, monkeypatch, fake_llm, api_key, audit_file):
    monkeypatch.setenv("RATE_LIMIT_PER_MINUTE", "1")
    app_module.limiter.reset()
    fake_llm(SQL)
    headers = {"X-API-Key": api_key}

    r1 = anon_client.post("/ask", json=BODY, headers=headers)
    r2 = anon_client.post("/ask", json=BODY, headers=headers)
    assert r1.status_code == 200, r1.text
    assert r2.status_code == 429, r2.text
    assert "Retry-After" in r2.headers

    records = _read_records(audit_file)
    assert len(records) == 2
    assert records[0]["status_code"] == 200
    assert records[0]["ok"] is True
    rec = records[1]
    assert rec["request_id"] == r2.headers["X-Request-ID"]
    assert rec["status_code"] == 429
    assert rec["ok"] is False
    assert rec["key_label"] == "default"
    assert "请求过于频繁" in rec["error"]
    assert rec["validation"] == []


def test_audit_503_unconfigured(anon_client, monkeypatch, fake_llm, audit_file):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.delenv("TEXT2SQL_API_KEYS", raising=False)
    fake_llm(SQL)

    r = anon_client.post("/ask", json=BODY)
    assert r.status_code == 503, r.text

    rec = _read_records(audit_file)[0]
    assert rec["status_code"] == 503
    assert rec["ok"] is False
    assert rec["key_label"] == "unconfigured"
    assert "TEXT2SQL_API_KEY" in rec["error"]
    assert rec["question"] == BODY["question"]


def test_audit_503_malformed_config(
    anon_client, monkeypatch, fake_llm, api_key, audit_file
):
    broken_secret = "broken-secret-key-9999"
    monkeypatch.setenv("TEXT2SQL_API_KEYS", f'{{"{broken_secret}": "bi"')
    fake_llm(SQL)

    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": api_key})
    assert r.status_code == 503, r.text

    rec = _read_records(audit_file)[0]
    assert rec["status_code"] == 503
    assert rec["ok"] is False
    assert rec["key_label"] == "config-error"
    assert "TEXT2SQL_API_KEYS" in rec["error"]

    text = audit_file.read_text(encoding="utf-8")
    assert broken_secret not in text
    assert broken_secret not in r.text


def test_audit_422_request_validation(anon_client, api_key, audit_file):
    headers = {"X-API-Key": api_key}
    r1 = anon_client.post("/ask", json={}, headers=headers)
    r2 = anon_client.post(
        "/ask", json={"question": "x", "source": "bad"}, headers=headers
    )
    assert r1.status_code == 422, r1.text
    assert r2.status_code == 422, r2.text

    records = _read_records(audit_file)
    assert len(records) == 2
    first, second = records
    assert first["status_code"] == 422
    assert first["ok"] is False
    assert first["key_label"] == "default"
    assert first["question"] is None
    assert first["source"] == "auto"
    assert "question" in first["error"]
    assert first["validation"] == []
    assert first["validation_ok"] is None

    assert second["question"] == "x"
    assert second["source"] == "bad"
    assert "source" in second["error"]


def test_audit_health_not_logged(anon_client, audit_file):
    r = anon_client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}
    assert not audit_file.exists()
    assert _read_records(audit_file) == []


def test_audit_multi_key_labels_and_no_plaintext(
    anon_client, monkeypatch, fake_llm, audit_file
):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEYS", f"{BI_KEY}:bi,{OPS_KEY}:ops")
    fake_llm(SQL)

    for key in (BI_KEY, OPS_KEY):
        r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": key})
        assert r.status_code == 200, r.text

    records = _read_records(audit_file)
    assert [rec["key_label"] for rec in records] == ["bi", "ops"]
    text = audit_file.read_text(encoding="utf-8")
    assert BI_KEY not in text
    assert OPS_KEY not in text


def test_audit_redacts_secrets_in_question_and_error(
    anon_client, monkeypatch, audit_file
):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEYS", f"{BI_KEY}:bi")

    def boom(question, source):
        raise RuntimeError(
            f'连接失败 password=hunter2 api_key={BI_KEY} token="tok-abc-123"'
        )

    monkeypatch.setattr(app_module.service, "ask", boom)
    r = anon_client.post(
        "/ask",
        json={
            "question": f"帮我看 {BI_KEY} 的 GMV password=hunter2",
            "source": "offline",
        },
        headers={"X-API-Key": BI_KEY},
    )
    assert r.status_code == 503, r.text

    rec = _read_records(audit_file)[0]
    text = audit_file.read_text(encoding="utf-8")
    assert BI_KEY not in text
    assert "hunter2" not in text
    assert "tok-abc-123" not in text
    assert "password=***" in rec["error"]
    assert "token=***" in rec["error"]
    assert "***" in rec["question"]
    assert rec["key_label"] == "bi"
    assert rec["status_code"] == 503
    assert rec["ok"] is False


def test_audit_compare_summary_ok_and_inconsistent(
    anon_client, monkeypatch, api_key, audit_file
):
    def side():
        return {
            "ok": True,
            "columns": ["category", "gmv"],
            "rows": [["电脑", 1.0]],
            "elapsed_ms": 1.0,
            "error": None,
            "validation": [],
            "validation_ok": True,
        }

    def response(consistent):
        return {
            "question": "实时和离线对账",
            "source": "compare",
            "offline": side(),
            "realtime": side(),
            "consistent": consistent,
        }

    monkeypatch.setattr(app_module.service, "ask", lambda q, s: response(True))
    r1 = anon_client.post(
        "/ask",
        json={"question": "实时和离线对账", "source": "compare"},
        headers={"X-API-Key": api_key},
    )
    assert r1.status_code == 200, r1.text

    monkeypatch.setattr(app_module.service, "ask", lambda q, s: response(False))
    r2 = anon_client.post(
        "/ask",
        json={"question": "实时和离线对账", "source": "compare"},
        headers={"X-API-Key": api_key},
    )
    assert r2.status_code == 200, r2.text

    records = _read_records(audit_file)
    assert len(records) == 2
    ok_rec, bad_rec = records
    assert ok_rec["resolved_source"] == "compare"
    assert ok_rec["ok"] is True
    assert ok_rec["error"] is None
    assert ok_rec["validation_ok"] is True

    assert bad_rec["resolved_source"] == "compare"
    assert bad_rec["status_code"] == 200
    assert bad_rec["ok"] is False
    assert bad_rec["error"] == "compare 结果不一致"
    assert bad_rec["validation_ok"] is True


def test_audit_write_failure_does_not_break_request(
    anon_client, monkeypatch, fake_llm, api_key, audit_file, capsys
):
    # 把审计路径指到一个已存在的目录：打开文件必失败，请求仍需成功
    monkeypatch.setenv("AUDIT_LOG_PATH", str(audit_file.parent))
    fake_llm(SQL)

    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": api_key})
    assert r.status_code == 200, r.text
    assert r.json()["ok"] is True

    captured = capsys.readouterr()
    assert "写审计日志失败" in captured.err
    assert api_key not in captured.err
    assert not audit_file.exists()


def test_audit_unhandled_exception_records_500(
    monkeypatch, api_key, audit_file
):
    # 返回不可 JSON 序列化的对象，触发路由层的未捕获异常
    monkeypatch.setattr(
        app_module.service, "ask", lambda q, s: {"ok": True, "bad": object()}
    )
    client = TestClient(app_module.app, raise_server_exceptions=False)

    r = client.post("/ask", json=BODY, headers={"X-API-Key": api_key})
    assert r.status_code == 500, r.text

    records = _read_records(audit_file)
    assert len(records) == 1
    rec = records[0]
    assert rec["status_code"] == 500
    assert rec["ok"] is False
    assert rec["key_label"] == "default"
    assert rec["question"] == BODY["question"]
    assert rec["error"]
