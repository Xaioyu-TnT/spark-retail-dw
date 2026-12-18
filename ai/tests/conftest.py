import os
import pathlib
import sys
import tempfile

import pytest
from fastapi.testclient import TestClient

# 以 ai/ 为工作目录运行时，让 app / service / llm 等模块可导入
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

# 测试用鉴权配置：必须在 import app 之前写入环境变量
TEST_API_KEY = "test-api-key"
os.environ["TEXT2SQL_API_KEY"] = TEST_API_KEY
# 清掉外部可能传入的多 Key / 限流配置，用例默认只启用旧单 Key、30 次/分钟
os.environ.pop("TEXT2SQL_API_KEYS", None)
os.environ.pop("RATE_LIMIT_PER_MINUTE", None)
# 审计日志先指向临时目录，保证任何请求都不会落进仓库；每个用例再由 audit_file 隔离
os.environ["AUDIT_LOG_PATH"] = str(
    pathlib.Path(tempfile.mkdtemp(prefix="text2sql-audit-")) / "ask_audit.jsonl"
)

import app as app_module  # noqa: E402


@pytest.fixture(scope="session")
def client():
    """默认带 X-API-Key 的 TestClient，现有 /ask 用例无需逐个加鉴权头。"""
    return TestClient(app_module.app, headers={"X-API-Key": TEST_API_KEY})


@pytest.fixture
def api_key():
    """测试用 API Key（与 conftest 写入的 TEXT2SQL_API_KEY 一致）。"""
    return TEST_API_KEY


@pytest.fixture(autouse=True)
def reset_rate_limiter():
    """每个用例前后清空限流计数，避免限流状态在用例之间互相影响。"""
    app_module.limiter.reset()
    yield
    app_module.limiter.reset()


@pytest.fixture(autouse=True)
def audit_file(tmp_path, monkeypatch):
    """每个用例使用独立审计日志文件（并返回其 Path），避免用例间与仓库互相影响。"""
    path = tmp_path / "ask_audit.jsonl"
    monkeypatch.setenv("AUDIT_LOG_PATH", str(path))
    return path


@pytest.fixture
def fake_llm(monkeypatch):
    """把 llm.analyze 固定成指定 SQL，测试不依赖真实模型。"""
    def _set(sql, assumption=""):
        monkeypatch.setattr(
            "llm.analyze",
            lambda schema, question: {"assumption": assumption, "sql": sql},
        )
    return _set
