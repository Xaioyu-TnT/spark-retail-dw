"""FastAPI 服务：把自然语言取数包成 /ask 接口。

鉴权、限流、审计（环境变量）：
    TEXT2SQL_API_KEYS      多 Key：`key1:label1,key2:label2` 或 JSON（见 api_keys.py）；
                           每个 Key 独立限流，审计只记 label。
    TEXT2SQL_API_KEY       兼容旧单 Key（label=default），可与多 Key 同时生效。
                           两者都未配置时 /ask 返回 503；缺失/错误 Key 返回 401。
    RATE_LIMIT_PER_MINUTE  每个 API Key 每 60 秒最多请求次数，默认 30；
                           超限返回 429，并带 Retry-After（秒）。
    AUDIT_LOG_PATH         /ask 审计 JSONL 路径，默认 ai/logs/ask_audit.jsonl；
                           响应头 X-Request-ID 可与审计记录对照。
    GET /health 公开，不鉴权、不限流、不写审计。

启动（本地 HTTP）：
    cd ai
    source ~/.text2sql_env
    export TEXT2SQL_API_KEY=your-secret
    uvicorn app:app --host 0.0.0.0 --port 8000

可选本地 HTTPS（自签证书仅用于本地/内网验证）：
    bash run_https.sh        # 等价于 uvicorn --ssl-keyfile ... --ssl-certfile ...
"""
import math
import os
import threading
import time
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

import api_keys
import service
from audit import AuditMiddleware

app = FastAPI(title="Text2SQL 取数服务", version="1.1.0")
app.add_middleware(AuditMiddleware)

DEFAULT_RATE_LIMIT_PER_MINUTE = 30
RATE_LIMIT_WINDOW_SECONDS = 60


class AskRequest(BaseModel):
    question: str = Field(..., min_length=1, description="中文取数问题")
    source: Literal["auto", "offline", "realtime", "compare"] = Field(
        "auto", description="auto / offline / realtime / compare"
    )


def _rate_limit_per_minute():
    """每个 key 每分钟的额度；未设置或非法值回退到默认 30。"""
    raw = os.getenv("RATE_LIMIT_PER_MINUTE", "").strip()
    if not raw:
        return DEFAULT_RATE_LIMIT_PER_MINUTE
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_RATE_LIMIT_PER_MINUTE
    return value if value > 0 else DEFAULT_RATE_LIMIT_PER_MINUTE


class RateLimiter:
    """按 key 计数的 60 秒固定窗口限流器，线程安全。

    窗口从该 key 的第一次请求开始计时：窗口内前 limit 次放行，之后拒绝并给出
    需要等待的秒数；窗口满 60 秒后计数自动清零。读写计数都在锁内完成，避免
    FastAPI 线程池并发时"读-改-写"交错导致超发。
    """

    def __init__(self, window_seconds: int = RATE_LIMIT_WINDOW_SECONDS):
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._windows: dict[str, tuple[float, int]] = {}

    def reset(self) -> None:
        """清空所有 key 的计数（测试隔离、运维重置用）。"""
        with self._lock:
            self._windows.clear()

    def hit(self, key: str, limit: int, now: float | None = None) -> tuple[bool, int]:
        """记一次请求，返回 (是否放行, 建议等待秒数)；now 可注入以便测试窗口边界。"""
        if now is None:
            now = time.monotonic()
        with self._lock:
            window_start, count = self._windows.get(key, (now, 0))
            if now - window_start >= self.window_seconds:
                window_start, count = now, 0
            if count >= limit:
                # 窗口内额度已用完：保持原窗口起点，算出还要等多久
                self._windows[key] = (window_start, count)
                retry_after = max(
                    1, math.ceil(self.window_seconds - (now - window_start))
                )
                return False, retry_after
            self._windows[key] = (window_start, count + 1)
            return True, 0


limiter = RateLimiter()


def _authenticate(request: Request) -> str:
    """校验 X-API-Key；返回实际 Key（只用于限流计数，绝不写日志）。

    服务端 Key 配置非法或未配置 → 503；请求缺失/错误 Key → 401。
    """
    config = api_keys.load_api_keys()
    provided = request.headers.get("X-API-Key", "")
    label, _ = config.resolve(provided)

    if config.error:
        raise HTTPException(
            status_code=503,
            detail="服务端 API Key 配置有误（TEXT2SQL_API_KEYS 格式非法），/ask 暂不可用；请检查配置后重启服务",
        )
    if not config.keys:
        raise HTTPException(
            status_code=503,
            detail="服务端未配置 TEXT2SQL_API_KEY / TEXT2SQL_API_KEYS，/ask 暂不可用；请配置该环境变量后重启服务",
        )
    if label is None:
        raise HTTPException(status_code=401, detail="缺少或错误的 X-API-Key 请求头")
    return provided


def _authorize(request: Request) -> str:
    """先鉴权、再限流：401/503 不消耗额度；超限时 429 并带 Retry-After。"""
    api_key = _authenticate(request)
    limit = _rate_limit_per_minute()
    allowed, retry_after = limiter.hit(api_key, limit)
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail=(
                f"请求过于频繁：每个 API Key 每 {RATE_LIMIT_WINDOW_SECONDS} 秒最多 "
                f"{limit} 次，请在 {retry_after} 秒后重试"
            ),
            headers={"Retry-After": str(retry_after)},
        )
    return api_key


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/ask", dependencies=[Depends(_authorize)])
def ask(req: AskRequest):
    try:
        return service.ask(req.question.strip(), req.source)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:  # LLM/网络/连接异常
        raise HTTPException(status_code=500, detail=f"{type(e).__name__}: {e}")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8000)
