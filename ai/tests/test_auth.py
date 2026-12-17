"""鉴权与限流：POST /ask 的 X-API-Key、503/401/429，以及 /health 公开性。"""
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

import app as app_module

GMV_SQL = (
    "SELECT category, SUM(amount) AS gmv "
    "FROM dwd_order_detail GROUP BY category ORDER BY category"
)
ASK_BODY = {"question": "各品类的 GMV 是多少", "source": "offline"}


@pytest.fixture
def anon_client():
    """不带默认鉴权头的客户端，方便逐次控制是否携带 X-API-Key。"""
    return TestClient(app_module.app)


def test_health_public(anon_client):
    r = anon_client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_ask_missing_key_returns_401(anon_client, fake_llm):
    fake_llm(GMV_SQL)
    r = anon_client.post("/ask", json=ASK_BODY)
    assert r.status_code == 401, r.text
    assert "X-API-Key" in r.json()["detail"]


def test_ask_wrong_key_returns_401(anon_client, fake_llm, api_key):
    fake_llm(GMV_SQL)
    # 完全错误的 key
    r = anon_client.post("/ask", json=ASK_BODY, headers={"X-API-Key": "wrong-key"})
    assert r.status_code == 401, r.text
    # 只少最后一个字符的“近似 key”也不放行
    r = anon_client.post("/ask", json=ASK_BODY, headers={"X-API-Key": api_key[:-1]})
    assert r.status_code == 401, r.text


def test_ask_unconfigured_key_returns_503(anon_client, monkeypatch, fake_llm):
    fake_llm(GMV_SQL)
    monkeypatch.delenv("TEXT2SQL_API_KEY", raising=False)
    r = anon_client.post("/ask", json=ASK_BODY)
    assert r.status_code == 503, r.text
    assert "TEXT2SQL_API_KEY" in r.json()["detail"]
    # 即使带任意 key，服务端未配置时也是 503（不是客户端 key 的问题）
    r = anon_client.post("/ask", json=ASK_BODY, headers={"X-API-Key": "whatever"})
    assert r.status_code == 503, r.text


def test_ask_correct_key_returns_200(anon_client, fake_llm, api_key):
    fake_llm(GMV_SQL)
    r = anon_client.post("/ask", json=ASK_BODY, headers={"X-API-Key": api_key})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["source"] == "offline"
    assert len(body["rows"]) == 6


def test_rate_limit_returns_429_with_retry_after(
    anon_client, monkeypatch, fake_llm, api_key
):
    monkeypatch.setenv("RATE_LIMIT_PER_MINUTE", "3")
    app_module.limiter.reset()
    fake_llm(GMV_SQL)
    headers = {"X-API-Key": api_key}

    for _ in range(3):
        r = anon_client.post("/ask", json=ASK_BODY, headers=headers)
        assert r.status_code == 200, r.text

    r = anon_client.post("/ask", json=ASK_BODY, headers=headers)
    assert r.status_code == 429, r.text
    retry_after = r.headers["Retry-After"]
    assert retry_after.isdigit()
    assert 1 <= int(retry_after) <= 60
    assert "请求过于频繁" in r.json()["detail"]


def test_unauthorized_requests_do_not_consume_quota(
    anon_client, monkeypatch, fake_llm, api_key
):
    monkeypatch.setenv("RATE_LIMIT_PER_MINUTE", "2")
    app_module.limiter.reset()
    fake_llm(GMV_SQL)

    # 错误 key / 缺失 key 都是 401，不能占用限流额度
    for _ in range(3):
        r = anon_client.post("/ask", json=ASK_BODY, headers={"X-API-Key": "wrong-key"})
        assert r.status_code == 401, r.text
    for _ in range(2):
        r = anon_client.post("/ask", json=ASK_BODY)
        assert r.status_code == 401, r.text

    # 正确 key 仍保有完整的 2 次额度
    headers = {"X-API-Key": api_key}
    for _ in range(2):
        r = anon_client.post("/ask", json=ASK_BODY, headers=headers)
        assert r.status_code == 200, r.text
    r = anon_client.post("/ask", json=ASK_BODY, headers=headers)
    assert r.status_code == 429, r.text


def test_default_rate_limit_is_30(anon_client, monkeypatch, api_key):
    """不配 RATE_LIMIT_PER_MINUTE 时默认 30 次/分钟：前 30 次放行，第 31 次才 429。"""
    monkeypatch.delenv("RATE_LIMIT_PER_MINUTE", raising=False)
    app_module.limiter.reset()
    # 这里只验证限流阈值，不重复查库；正常 /ask 行为由其他用例覆盖
    monkeypatch.setattr(app_module.service, "ask", lambda question, source: {"ok": True})
    headers = {"X-API-Key": api_key}

    for i in range(30):
        r = anon_client.post("/ask", json=ASK_BODY, headers=headers)
        assert r.status_code == 200, (i, r.text)

    r = anon_client.post("/ask", json=ASK_BODY, headers=headers)
    assert r.status_code == 429, r.text
    assert 1 <= int(r.headers["Retry-After"]) <= 60


def test_rate_limiter_window_boundary_and_per_key_isolation():
    """固定窗口：60 秒内计数，过期清零；不同 key 互不影响；Retry-After 精确到秒。"""
    limiter = app_module.RateLimiter(window_seconds=60)
    assert limiter.hit("key-a", limit=2, now=1000.0) == (True, 0)
    assert limiter.hit("key-a", limit=2, now=1000.5) == (True, 0)

    allowed, retry_after = limiter.hit("key-a", limit=2, now=1010.0)
    assert allowed is False
    assert retry_after == 50  # 窗口从 1000.0 开始，到 1060.0 结束

    # 另一个 key 独立计数
    assert limiter.hit("key-b", limit=2, now=1010.0) == (True, 0)
    # 到 1060.0 窗口已过期，key-a 重新放行
    assert limiter.hit("key-a", limit=2, now=1060.0) == (True, 0)


def test_rate_limiter_is_thread_safe():
    """并发打满时放行次数刚好等于限额，不会因竞态超发。"""
    limiter = app_module.RateLimiter(window_seconds=60)
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(
            pool.map(lambda _: limiter.hit("key", 30, now=1000.0), range(100))
        )
    assert sum(1 for allowed, _ in results if allowed) == 30
    assert sum(1 for allowed, _ in results if not allowed) == 70
