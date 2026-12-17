import pathlib
import sys

import pytest
from fastapi.testclient import TestClient

# 以 ai/ 为工作目录运行时，让 app / service / llm 等模块可导入
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import app as app_module  # noqa: E402


@pytest.fixture(scope="session")
def client():
    return TestClient(app_module.app)


@pytest.fixture
def fake_llm(monkeypatch):
    """把 llm.analyze 固定成指定 SQL，测试不依赖真实模型。"""
    def _set(sql, assumption=""):
        monkeypatch.setattr(
            "llm.analyze",
            lambda schema, question: {"assumption": assumption, "sql": sql},
        )
    return _set
