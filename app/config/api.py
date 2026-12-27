"""统一应用与 API 路径前缀定义，严禁双拼接或注入 /dev 前缀。"""

from __future__ import annotations

from pathlib import Path

from .env import load_raw_env

APPLICATION_PREFIX = "/artisan-engine/wisp"
DEFAULT_API_PREFIX = "/artisan-engine/wisp/api"


def normalize_api_prefix(raw: str | None) -> str:
    """规范化首斜杠、去尾斜杠；空值默认 /artisan-engine/wisp/api。"""
    value = (raw or "").strip()
    if not value:
        return DEFAULT_API_PREFIX
    if not value.startswith("/"):
        value = f"/{value}"
    while "//" in value:
        value = value.replace("//", "/")
    value = value.rstrip("/")
    if not value:
        return DEFAULT_API_PREFIX
    if value.count(APPLICATION_PREFIX) > 1 or value.count(DEFAULT_API_PREFIX) > 1 or "/api/api" in value:
        raise ValueError(f"APP_PATH_PREFIX 存在重复前缀拼接：{value}")
    return value


def resolve_api_prefix(env_file: str | Path | None = None) -> str:
    """从配置源解析并规范化 API_PREFIX。"""
    raw_env = load_raw_env(env_file)
    return normalize_api_prefix(raw_env.get("APP_PATH_PREFIX"))


API_PREFIX = resolve_api_prefix()
