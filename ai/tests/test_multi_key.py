"""多 Key 配置与旧 Key 兼容：逗号/JSON 解析、独立限流、401/503。"""
import pytest
from fastapi.testclient import TestClient

import app as app_module
from api_keys import LEGACY_LABEL, load_api_keys

SQL = (
    "SELECT category, SUM(amount) AS gmv "
    "FROM dwd_order_detail GROUP BY category ORDER BY category"
)
BODY = {"question": "各品类的 GMV 是多少", "source": "offline"}
BI_KEY = "bi-secret-key-0001"
OPS_KEY = "ops-secret-key-0002"
JSON_KEY_A = "json-secret-key-0003"
JSON_KEY_B = "json-secret-key-0004"


@pytest.fixture
def anon_client():
    return TestClient(app_module.app)


def test_comma_keys_legacy_and_invalid_keys(anon_client, monkeypatch, fake_llm, api_key):
    monkeypatch.setenv("TEXT2SQL_API_KEYS", f"{BI_KEY}:bi,{OPS_KEY}:ops")
    fake_llm(SQL)

    # 多 Key 里的两个 Key + 旧单 Key（conftest 的 TEXT2SQL_API_KEY）都能用
    for key in (BI_KEY, OPS_KEY, api_key):
        r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": key})
        assert r.status_code == 200, r.text

    assert anon_client.post("/ask", json=BODY).status_code == 401
    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": "wrong-key"})
    assert r.status_code == 401, r.text


def test_each_api_key_has_independent_rate_limit(anon_client, monkeypatch, fake_llm):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEYS", f"{BI_KEY}:bi,{OPS_KEY}:ops")
    monkeypatch.setenv("RATE_LIMIT_PER_MINUTE", "2")
    app_module.limiter.reset()
    fake_llm(SQL)

    # 每个 Key 各 2 次额度：bi 用完 429 后，ops 仍有完整额度
    for key in (BI_KEY, OPS_KEY):
        headers = {"X-API-Key": key}
        for _ in range(2):
            r = anon_client.post("/ask", json=BODY, headers=headers)
            assert r.status_code == 200, r.text
        r = anon_client.post("/ask", json=BODY, headers=headers)
        assert r.status_code == 429, r.text
        assert 1 <= int(r.headers["Retry-After"]) <= 60


@pytest.mark.parametrize(
    "raw_multi",
    [
        f'{{"{JSON_KEY_A}": "bi", "{JSON_KEY_B}": "ops"}}',
        f'[{{"key": "{JSON_KEY_A}", "label": "bi"}}, '
        f'{{"key": "{JSON_KEY_B}", "label": "ops"}}]',
    ],
    ids=["json-object", "json-list"],
)
def test_json_formats_authenticate_each_key(anon_client, monkeypatch, fake_llm, raw_multi):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEYS", raw_multi)
    fake_llm(SQL)

    for key in (JSON_KEY_A, JSON_KEY_B):
        r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": key})
        assert r.status_code == 200, r.text
    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": "not-a-key"})
    assert r.status_code == 401, r.text


def test_no_keys_configured_returns_503(anon_client, monkeypatch, fake_llm):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.delenv("TEXT2SQL_API_KEYS", raising=False)
    fake_llm(SQL)

    r = anon_client.post("/ask", json=BODY)
    assert r.status_code == 503, r.text
    detail = r.json()["detail"]
    assert "TEXT2SQL_API_KEY" in detail
    assert "TEXT2SQL_API_KEYS" in detail


def test_malformed_multi_key_config_fails_closed(
    anon_client, monkeypatch, fake_llm, api_key
):
    broken_secret = "broken-secret-key-9999"
    # 少一个右花括号：格式非法
    monkeypatch.setenv("TEXT2SQL_API_KEYS", f'{{"{broken_secret}": "bi"')
    fake_llm(SQL)

    # 旧单 Key 仍然配置着，但新配置写错时必须整体拒绝，不能悄悄退回旧 Key
    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": api_key})
    assert r.status_code == 503, r.text
    assert "TEXT2SQL_API_KEYS" in r.json()["detail"]
    assert broken_secret not in r.text

    r = anon_client.post("/ask", json=BODY, headers={"X-API-Key": broken_secret})
    assert r.status_code == 503, r.text
    assert broken_secret not in r.text


def test_parse_comma_auto_label_and_resolve(monkeypatch):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEYS", "k1:bi,k2,k3:ops")

    config = load_api_keys()
    assert config.error is None
    assert config.keys == {"k1": "bi", "k2": "key-2", "k3": "ops"}
    assert config.resolve("k1") == ("bi", "bi")
    assert config.resolve("k2") == ("key-2", "key-2")
    assert config.resolve(None) == (None, "anonymous")
    assert config.resolve("") == (None, "anonymous")
    assert config.resolve("bad-key") == (None, "unknown")


def test_legacy_key_merge_and_duplicate_label_precedence(monkeypatch):
    monkeypatch.delenv("TEXT2SQL_API_KEYS", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEY", "legacy-key-1")
    config = load_api_keys()
    assert config.keys == {"legacy-key-1": LEGACY_LABEL}
    assert config.resolve("legacy-key-1") == (LEGACY_LABEL, LEGACY_LABEL)

    # 同一 Key 同时出现时，label 以 TEXT2SQL_API_KEYS 为准
    monkeypatch.setenv("TEXT2SQL_API_KEYS", "legacy-key-1:from-multi,other-key:ops")
    config = load_api_keys()
    assert config.keys == {"legacy-key-1": "from-multi", "other-key": "ops"}

    # 多 Key 里没包含旧 Key 时，旧 Key 以 default 标签追加
    monkeypatch.setenv("TEXT2SQL_API_KEYS", "other-key:ops")
    monkeypatch.setenv("TEXT2SQL_API_KEY", "legacy-key-2")
    config = load_api_keys()
    assert config.keys == {"other-key": "ops", "legacy-key-2": LEGACY_LABEL}


def test_json_forms_parse_and_auto_label(monkeypatch):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)

    monkeypatch.setenv("TEXT2SQL_API_KEYS", '{"a": "bi", "b": ""}')
    config = load_api_keys()
    assert config.error is None
    assert config.keys == {"a": "bi", "b": "key-2"}

    monkeypatch.setenv(
        "TEXT2SQL_API_KEYS", '[{"key": "c"}, {"key": "d", "label": "ops"}]'
    )
    config = load_api_keys()
    assert config.error is None
    assert config.keys == {"c": "key-1", "d": "ops"}


@pytest.mark.parametrize(
    "raw_multi, secret",
    [
        ('{"super-secret-json-key": "bi"', "super-secret-json-key"),
        ("k1:bi,super-secret-k2:ops,", "super-secret-k2"),
        (":bi", "bi"),
        ('["super-secret-item"]', "super-secret-item"),
        ('{"super-secret-json-key": 123}', "super-secret-json-key"),
        ('{"k": "' + "x" * 65 + '"}', "xxxx"),
        ('{"k": "bad\\nlabel"}', "bad"),
    ],
    ids=[
        "broken-json",
        "empty-entry",
        "missing-key",
        "list-item-not-object",
        "label-not-string",
        "label-too-long",
        "label-control-char",
    ],
)
def test_invalid_multi_key_config_reports_error_without_leaking(raw_multi, secret, monkeypatch):
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    monkeypatch.setenv("TEXT2SQL_API_KEYS", raw_multi)

    config = load_api_keys()
    assert config.error is not None
    assert config.keys == {}
    assert config.resolve("whatever") == (None, "config-error")
    assert secret not in config.error
