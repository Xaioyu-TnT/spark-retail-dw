"""审计日志 + ASGI 中间件：POST /ask 每次请求写一行 JSONL。

记录字段（一行一个 JSON 对象）：
    request_id        请求 ID（同时通过响应头 X-Request-ID 返回，便于对照）
    ts                请求开始时间（UTC，ISO-8601，毫秒精度）
    key_label         Key 标签：多 Key 的 label / default / anonymous / unknown /
                      unconfigured / config-error；绝不写明文 Key
    question          请求里的 question（解析失败为 null；超长截断到 1000 字符）
    source            请求里的 source（缺省 auto；解析失败为 null）
    resolved_source   实际使用的数据源（仅成功响应有值）
    status_code       HTTP 状态码
    elapsed_ms        处理耗时（毫秒，保留 2 位小数）
    ok                是否成功：单源取响应 ok；compare 要求两边 ok 且一致；非 2xx 为 false
    error             错误摘要（脱敏 + 截断到 300 字符；无错误为 null）
    validation        断言校验问题摘要（最多 10 条，每条最多 200 字符）
    validation_ok     断言是否全过（非 200 或响应没有该字段时为 null）

规则：
- 只记录 POST /ask；/health 和其他路径不记（/health 保持轻量公开）。
- 路径由 AUDIT_LOG_PATH 控制，默认 ai/logs/ask_audit.jsonl；相对路径按进程 cwd 解析。
- 不记录请求头与明文 Key；错误/问题里出现的已知 Key、sk-*、Bearer、password= 等会被脱敏。
- 写日志失败（磁盘权限等）只向 stderr 报错，不影响 /ask 响应（fail-open）。
"""
import datetime
import json
import os
import pathlib
import re
import sys
import threading
import time
import uuid

import api_keys

DEFAULT_AUDIT_LOG_PATH = pathlib.Path(__file__).resolve().parent / "logs" / "ask_audit.jsonl"
MAX_QUESTION_CHARS = 1000
MAX_ERROR_CHARS = 300
MAX_VALIDATION_ITEMS = 10
MAX_VALIDATION_CHARS = 200

# 敏感串兜底脱敏：即使异常文本里带出配置，也不落盘
_SECRET_PATTERNS = (
    (
        re.compile(
            r"""(?i)["']?(password|passwd|pwd|api[\s_-]?key|access[\s_-]?key|secret|token)["']?"""
            r"""\s*[=:]\s*["']?[^\s,;'"]+["']?"""
        ),
        r"\1=***",
    ),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]{8,}=*"), "Bearer ***"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{6,}\b"), "sk-***"),
)


def utc_now_iso() -> str:
    """当前 UTC 时间，ISO-8601 毫秒精度（例如 2026-12-18T12:34:56.789+00:00）。"""
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")


def audit_log_path() -> pathlib.Path:
    """审计 JSONL 路径：AUDIT_LOG_PATH 优先，否则 ai/logs/ask_audit.jsonl。"""
    raw = os.getenv("AUDIT_LOG_PATH", "").strip()
    if not raw:
        return DEFAULT_AUDIT_LOG_PATH
    return pathlib.Path(raw).expanduser()


def _secret_values() -> tuple[str, ...]:
    """需要从审计文本里抹掉的敏感值（配置的 API Key、LLM Key、MySQL 密码等）。"""
    values = {key for key in api_keys.load_api_keys().secret_values() if key}
    for env_name in ("LLM_API_KEY", "TEXT2SQL_API_KEY", "TEXT2SQL_API_KEYS", "MYSQL_PASSWORD"):
        raw = os.getenv(env_name, "").strip()
        if raw and len(raw) >= 4:
            values.add(raw)
    # 长的先替换，避免短串先破坏长串
    return tuple(sorted(values, key=len, reverse=True))


def _redact_with(text: str, secrets: tuple[str, ...]) -> str:
    result = text
    for secret in secrets:
        if secret:
            result = result.replace(secret, "***")
    for pattern, replacement in _SECRET_PATTERNS:
        result = pattern.sub(replacement, result)
    return result


def redact_text(text: str) -> str:
    """对任意文本做敏感串脱敏（对外暴露，便于测试/复用）。"""
    return _redact_with(text, _secret_values())


def _clip(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[:limit] + "…"


def _parse_json_body(raw_body: bytes):
    if not raw_body:
        return None
    try:
        return json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def _as_text(value) -> str:
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return str(value)


def _detail_text(detail) -> str:
    """把 FastAPI 的 detail（字符串 / 422 列表 / 对象）压成一行错误摘要。"""
    if isinstance(detail, str):
        return detail
    if isinstance(detail, list):
        parts = []
        for item in detail:
            if isinstance(item, dict):
                loc = item.get("loc")
                msg = item.get("msg")
                loc_str = (
                    ".".join(str(x) for x in loc)
                    if isinstance(loc, (list, tuple))
                    else (str(loc) if loc else "")
                )
                if loc_str and msg:
                    parts.append(f"{loc_str}: {msg}")
                elif msg:
                    parts.append(str(msg))
                else:
                    parts.append(_as_text(item))
            else:
                parts.append(_as_text(item))
        return "; ".join(parts)
    if detail is None:
        return ""
    return _as_text(detail)


def _summarize_response(
    status_code: int, raw_body: bytes, exception: BaseException | None = None
) -> dict:
    """从响应体/异常提取 ok、error、validation、resolved_source 摘要。"""
    payload = _parse_json_body(raw_body)
    resp = payload if isinstance(payload, dict) else {}

    resolved_source = None
    ok = False
    error = None
    validation: list[str] = []
    validation_ok = None

    if exception is not None:
        error = f"{type(exception).__name__}: {exception}"
    elif 200 <= status_code < 300:
        if isinstance(resp.get("source"), str):
            resolved_source = resp["source"]

        if "offline" in resp or "realtime" in resp:
            # compare 模式：两边都成功且结果一致才算 ok
            side_errors: list[str] = []
            side_validation: list[str] = []
            validation_flags: list[bool] = []
            sides_ok = True
            for side_name in ("offline", "realtime"):
                side = resp.get(side_name)
                if not isinstance(side, dict):
                    sides_ok = False
                    side_errors.append(f"{side_name}: 缺少结果")
                    validation_flags.append(False)
                    continue
                if side.get("ok") is not True:
                    sides_ok = False
                side_error = side.get("error")
                if isinstance(side_error, str) and side_error.strip():
                    side_errors.append(f"{side_name}: {side_error.strip()}")
                elif side.get("ok") is not True:
                    side_errors.append(f"{side_name}: 执行失败")
                raw_side_validation = side.get("validation")
                if isinstance(raw_side_validation, list):
                    side_validation.extend(
                        f"{side_name}: {_as_text(item)}" for item in raw_side_validation
                    )
                validation_flags.append(side.get("validation_ok") is True)
            consistent = resp.get("consistent")
            ok = sides_ok and consistent is True
            validation = side_validation
            validation_ok = bool(validation_flags) and all(validation_flags)
            error = "; ".join(side_errors) if side_errors else None
            if not ok and error is None:
                error = "compare 结果不一致"
        else:
            body_ok = resp.get("ok")
            ok = body_ok if isinstance(body_ok, bool) else (status_code == 200)
            body_error = resp.get("error")
            error = (
                body_error.strip()
                if isinstance(body_error, str) and body_error.strip()
                else None
            )
            raw_validation = resp.get("validation")
            if isinstance(raw_validation, list):
                validation = [_as_text(item) for item in raw_validation]
            if isinstance(resp.get("validation_ok"), bool):
                validation_ok = resp["validation_ok"]
    else:
        detail = resp.get("detail")
        if detail is not None:
            error = _detail_text(detail)
        elif raw_body:
            error = raw_body.decode("utf-8", errors="replace").strip()

    if not error and not (200 <= status_code < 300):
        error = f"HTTP {status_code}"

    return {
        "ok": bool(ok),
        "error": error or None,
        "validation": validation,
        "validation_ok": validation_ok,
        "resolved_source": resolved_source,
    }


def _extract_request(raw_body: bytes) -> tuple[str | None, str | None]:
    """从请求体提取 question/source；source 缺省按 API 语义记为 auto。"""
    payload = _parse_json_body(raw_body)
    if not isinstance(payload, dict):
        return None, None
    question = payload.get("question")
    source = payload.get("source", "auto")
    return (
        question if isinstance(question, str) else None,
        source if isinstance(source, str) else None,
    )


def build_record(
    *,
    request_id: str,
    ts: str,
    key_label: str,
    question: str | None,
    source: str | None,
    status_code: int,
    elapsed_ms: float,
    response_body: bytes,
    exception: BaseException | None = None,
) -> dict:
    """组装一条审计记录；所有字符串字段统一脱敏/截断，Key 只以 label 出现。"""
    secrets = _secret_values()
    summary = _summarize_response(status_code, response_body, exception)

    def clean(value: str | None, limit: int | None = None) -> str | None:
        if value is None:
            return None
        text = _redact_with(value, secrets)
        if limit is not None:
            text = _clip(text, limit)
        return text

    validation = [
        clean(item, MAX_VALIDATION_CHARS) or ""
        for item in summary["validation"][:MAX_VALIDATION_ITEMS]
    ]
    resolved_source = summary["resolved_source"]
    return {
        "request_id": request_id,
        "ts": ts,
        "key_label": clean(key_label, None) or "unknown",
        "question": clean(question, MAX_QUESTION_CHARS),
        "source": clean(source, None),
        "resolved_source": clean(resolved_source, None) if resolved_source is not None else None,
        "status_code": int(status_code),
        "elapsed_ms": round(float(elapsed_ms), 2),
        "ok": bool(summary["ok"]),
        "error": clean(summary["error"], MAX_ERROR_CHARS),
        "validation": validation,
        "validation_ok": summary["validation_ok"],
    }


class AuditLogger:
    """线程安全的 JSONL 追加器；每次写入时按 AUDIT_LOG_PATH 解析路径。"""

    def __init__(self, path_provider=audit_log_path):
        self._path_provider = path_provider
        self._lock = threading.Lock()

    def write(self, record: dict) -> None:
        with self._lock:
            try:
                line = json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
                path = self._path_provider()
                path.parent.mkdir(parents=True, exist_ok=True)
                with open(path, "a", encoding="utf-8") as fh:
                    fh.write(line)
            except Exception as exc:  # 审计失败不打断取数；不打印路径/异常详情，避免泄露配置
                print(
                    f"[audit] 写审计日志失败（{type(exc).__name__}），本条未落盘",
                    file=sys.stderr,
                )


audit_logger = AuditLogger()


def _request_header(scope, name: bytes) -> str:
    target = name.lower()
    for header_name, header_value in scope.get("headers", []):
        if header_name.lower() == target:
            return header_value.decode("latin-1")
    return ""


def _should_audit(scope) -> bool:
    return (
        scope.get("type") == "http"
        and scope.get("method") == "POST"
        and scope.get("path") == "/ask"
    )


async def _read_request_body(receive) -> bytes:
    """先把请求体完整读出来，便于审计 question/source；随后重放给 FastAPI。"""
    chunks: list[bytes] = []
    while True:
        message = await receive()
        message_type = message.get("type")
        if message_type == "http.disconnect":
            break
        if message_type != "http.request":
            continue
        chunks.append(message.get("body") or b"")
        if not message.get("more_body", False):
            break
    return b"".join(chunks)


def _replay_receive(body: bytes):
    delivered = False

    async def replay():
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    return replay


class AuditMiddleware:
    """纯 ASGI 中间件：只审计 POST /ask，并给响应加 X-Request-ID。

    审计同时覆盖成功、业务失败（200 + ok=false）、401/429/503、422 与未捕获异常。
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if not _should_audit(scope):
            await self.app(scope, receive, send)
            return

        request_id = uuid.uuid4().hex
        started = time.perf_counter()
        ts = utc_now_iso()

        body = await _read_request_body(receive)
        question, source = _extract_request(body)
        provided_key = _request_header(scope, b"x-api-key")
        _, key_label = api_keys.load_api_keys().resolve(provided_key)

        status_code = 500
        response_chunks: list[bytes] = []
        response_started = False

        async def send_wrapper(message):
            nonlocal status_code, response_started
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                response_started = True
                headers = [
                    (name, value)
                    for name, value in message.get("headers", [])
                    if name.lower() != b"x-request-id"
                ]
                headers.append((b"x-request-id", request_id.encode("ascii")))
                message = {**message, "headers": headers}
            elif message["type"] == "http.response.body":
                response_chunks.append(message.get("body") or b"")
            await send(message)

        exception: Exception | None = None
        try:
            await self.app(scope, _replay_receive(body), send_wrapper)
        except Exception as exc:
            exception = exc
            if not response_started:
                status_code = 500
            raise
        finally:
            record = build_record(
                request_id=request_id,
                ts=ts,
                key_label=key_label,
                question=question,
                source=source,
                status_code=status_code,
                elapsed_ms=(time.perf_counter() - started) * 1000,
                response_body=b"".join(response_chunks),
                exception=exception,
            )
            audit_logger.write(record)
