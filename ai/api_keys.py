"""API Key 配置：多 Key + 旧单 Key 兼容（只负责解析/校验，不写日志）。

环境变量：
    TEXT2SQL_API_KEYS   多 Key，支持两种写法：
                        1) 逗号：key1:label1,key2:label2
                           - label 可省略，自动用 key-1、key-2…（按条目序号）
                           - 按第一个冒号切分；key 本身不能含逗号/冒号，这种情况请用 JSON
                        2) JSON：{"key1": "label1", "key2": "label2"}
                           或 [{"key": "key1", "label": "label1"}, ...]
    TEXT2SQL_API_KEY    旧版单 Key；label 固定为 "default"，仍可单独或与多 Key 一起使用。

约定：
- 两个变量可同时生效：TEXT2SQL_API_KEYS 里的 Key + 旧 Key 都会被接受；
  同一个 Key 同时出现时，label 以 TEXT2SQL_API_KEYS 为准。
- TEXT2SQL_API_KEYS 写了但格式非法时整体报错（fail closed）：/ask 返回 503，
  不会悄悄退回旧 Key，避免"新配置写错却用旧 Key 放行"。
- 审计日志只写 label；label 建议唯一且不要填明文 Key（审计侧仍会再做一次脱敏）。
"""
import json
import os
import secrets
from dataclasses import dataclass

ENV_MULTI = "TEXT2SQL_API_KEYS"
ENV_LEGACY = "TEXT2SQL_API_KEY"
LEGACY_LABEL = "default"
MAX_LABEL_CHARS = 64


class ApiKeyConfigError(ValueError):
    """API Key 配置格式错误；错误消息里不包含 Key 明文。"""


@dataclass(frozen=True)
class ApiKeyConfig:
    """解析后的 Key 配置。keys 是 key -> label（只在内存使用，不写日志）。"""

    keys: dict[str, str]
    error: str | None = None

    def resolve(self, provided: str | None) -> tuple[str | None, str]:
        """校验请求头里的 Key，返回 (命中的 label, 审计用标签)。

        审计标签取值：config-error / unconfigured / anonymous / unknown / 命中的 label。
        用 secrets.compare_digest 比较，并遍历完所有 Key 再判断，避免提前退出泄露位置信息。
        """
        if self.error:
            return None, "config-error"
        if not self.keys:
            return None, "unconfigured"
        if not provided:
            return None, "anonymous"
        provided_bytes = provided.encode("utf-8")
        matched_label = None
        for key, label in self.keys.items():
            if secrets.compare_digest(provided_bytes, key.encode("utf-8")):
                matched_label = label
        if matched_label is None:
            return None, "unknown"
        return matched_label, matched_label

    def secret_values(self) -> tuple[str, ...]:
        """配置里的 Key 明文，仅供审计脱敏使用，不对外返回。"""
        return tuple(self.keys)


def _validate_label(label: str) -> str:
    label = label.strip()
    if not label:
        raise ApiKeyConfigError("label 不能为空")
    if len(label) > MAX_LABEL_CHARS:
        raise ApiKeyConfigError(f"label 不能超过 {MAX_LABEL_CHARS} 个字符")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in label):
        raise ApiKeyConfigError("label 不能包含控制字符")
    return label


def _normalize_label(raw_label, index: int) -> str:
    """label 缺省/空白时自动用 key-{序号}，避免把明文 Key 当 label。"""
    if raw_label is None:
        return f"key-{index}"
    if not isinstance(raw_label, str):
        raise ApiKeyConfigError(f"第 {index} 个 label 必须是字符串")
    label = raw_label.strip()
    if not label:
        return f"key-{index}"
    return _validate_label(label)


def _parse_comma(raw: str) -> dict[str, str]:
    keys: dict[str, str] = {}
    for index, part in enumerate(raw.split(","), start=1):
        item = part.strip()
        if not item:
            raise ApiKeyConfigError(f"第 {index} 个条目为空")
        key_part, sep, label_part = item.partition(":")
        key = key_part.strip()
        if not key:
            raise ApiKeyConfigError(f"第 {index} 个条目缺少 key")
        keys[key] = _normalize_label(label_part if sep else None, index)
    return keys


def _parse_json(raw: str) -> dict[str, str]:
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ApiKeyConfigError(
            f"JSON 解析失败：{exc.msg}（第 {exc.lineno} 行第 {exc.colno} 列）"
        ) from None
    keys: dict[str, str] = {}
    if isinstance(data, dict):
        for index, (key, raw_label) in enumerate(data.items(), start=1):
            if not isinstance(key, str) or not key.strip():
                raise ApiKeyConfigError(f"第 {index} 个 key 必须是非空字符串")
            keys[key.strip()] = _normalize_label(raw_label, index)
    elif isinstance(data, list):
        for index, item in enumerate(data, start=1):
            if not isinstance(item, dict):
                raise ApiKeyConfigError(f"第 {index} 个元素必须是对象")
            key = item.get("key")
            if not isinstance(key, str) or not key.strip():
                raise ApiKeyConfigError(f"第 {index} 个元素缺少非空字符串 key")
            keys[key.strip()] = _normalize_label(item.get("label"), index)
    else:
        raise ApiKeyConfigError("JSON 必须是对象或数组")
    return keys


def load_api_keys() -> ApiKeyConfig:
    """从环境变量读取 Key 配置；每次调用都重新读，便于测试与热更新。"""
    raw_multi = os.getenv(ENV_MULTI, "").strip()
    legacy = os.getenv(ENV_LEGACY, "").strip()

    multi: dict[str, str] = {}
    if raw_multi:
        try:
            if raw_multi.startswith(("{", "[")):
                multi = _parse_json(raw_multi)
            else:
                multi = _parse_comma(raw_multi)
        except ApiKeyConfigError as exc:
            return ApiKeyConfig(keys={}, error=str(exc))

    keys = dict(multi)
    if legacy and legacy not in keys:
        keys[legacy] = LEGACY_LABEL
    return ApiKeyConfig(keys=keys)
