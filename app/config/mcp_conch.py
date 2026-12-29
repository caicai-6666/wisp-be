"""外部 Artisan Conch MCP（Streamable HTTP + Claim-Check）强类型配置。"""

from __future__ import annotations

import math
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .env import load_raw_env

DEFAULT_MCP_CONCH_BASE_URL = "http://127.0.0.1:11100/artisan-engine/forge"

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off"})


def _parse_bool(raw: str | None, *, key: str, default: bool = False) -> bool:
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in _TRUE_VALUES:
        return True
    if lowered in _FALSE_VALUES:
        return False
    raise ValueError(f"{key} 布尔值格式不合法：{raw!r}")


def _parse_float(raw: str, *, key: str) -> float:
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{key} 必须为合法浮点数：{raw!r}") from exc
    if not math.isfinite(value):
        raise ValueError(f"{key} 必须为有限数值：{raw!r}")
    return value


def _parse_int(raw: str, *, key: str) -> int:
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{key} 必须为合法整数：{raw!r}") from exc


def _normalize_http_url(url: str, *, allow_empty: bool) -> str:
    """校验并规范化 HTTP/HTTPS 地址（禁止控制字符、空白、userinfo 与反斜杠，去除尾斜杠）。"""
    if not isinstance(url, str):
        raise ValueError("MCP Conch URL 必须为字符串。")
    if url == "":
        if allow_empty:
            return ""
        raise ValueError("MCP Conch URL 不能为空。")
    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in url):
        raise ValueError("MCP Conch URL 不能包含空白或控制字符。")
    if "\\" in url:
        raise ValueError("MCP Conch URL 不能包含反斜杠。")

    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise ValueError("MCP Conch URL 仅允许 http 或 https 协议。")
    if not parsed.hostname:
        raise ValueError("MCP Conch URL 必须包含非空主机名。")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ValueError("MCP Conch URL 禁止包含用户名或密码信息。")
    try:
        _ = parsed.port
    except ValueError as exc:
        raise ValueError("MCP Conch URL 端口格式不合法。") from exc

    normalized = url.rstrip("/")
    if not normalized:
        raise ValueError("MCP Conch URL 不能为空。")
    return normalized


class McpConchSettings(BaseModel):
    """强类型 WISP_MCP_CONCH_* 与上传原件自动转换配置项。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    enabled: bool = Field(default=False)
    base_url: str = Field(default=DEFAULT_MCP_CONCH_BASE_URL)
    files_base_url: str = Field(default="")
    timeout_seconds: float = Field(default=75.0, ge=5.0, le=600.0)
    caller_app: str = Field(default="wisp", min_length=1, max_length=64)
    allow_sensitive_artifacts: bool = Field(default=False)
    max_output_files: int = Field(default=10, ge=1, le=50)
    artifact_auto_convert_enabled: bool = Field(default=False)
    artifact_convert_sync_wait_seconds: float = Field(default=15.0, gt=0.0, le=300.0)
    artifact_convert_allow_sensitive: bool = Field(default=False)

    @field_validator("base_url")
    @classmethod
    def _validate_base_url(cls, value: str) -> str:
        return _normalize_http_url(value, allow_empty=False)

    @field_validator("files_base_url")
    @classmethod
    def _validate_files_base_url(cls, value: str) -> str:
        return _normalize_http_url(value, allow_empty=True)

    @field_validator("timeout_seconds")
    @classmethod
    def _validate_timeout_seconds(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("WISP_MCP_CONCH_TIMEOUT_SECONDS 必须为有限数值。")
        return value

    @field_validator("artifact_convert_sync_wait_seconds")
    @classmethod
    def _validate_artifact_convert_sync_wait_seconds(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS 必须为有限数值。")
        return value

    @field_validator("caller_app")
    @classmethod
    def _validate_caller_app(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("WISP_MCP_CONCH_CALLER_APP 不能为空白字符串。")
        return cleaned

    @model_validator(mode="after")
    def _validate_auto_convert_requires_enabled(self) -> McpConchSettings:
        if self.artifact_auto_convert_enabled is True and not self.enabled:
            raise ValueError("WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true 时必须同时启用 WISP_MCP_CONCH_ENABLED=true。")
        return self

    @property
    def resolved_files_base_url(self) -> str:
        """返回最终生效的 Claim-Check /files 基地址。"""
        return self.files_base_url if self.files_base_url else f"{self.base_url}/files"


def load_mcp_conch_settings(env_file: str | Path | None = None) -> McpConchSettings:
    """从 .env 与进程环境变量加载 WISP_MCP_CONCH_* 配置。"""
    env = load_raw_env(env_file)

    enabled = _parse_bool(env.get("WISP_MCP_CONCH_ENABLED"), key="WISP_MCP_CONCH_ENABLED", default=False)
    raw_base_url = env.get("WISP_MCP_CONCH_BASE_URL")
    base_url = DEFAULT_MCP_CONCH_BASE_URL if (raw_base_url is None or raw_base_url == "") else raw_base_url

    raw_files_base_url = env.get("WISP_MCP_CONCH_FILES_BASE_URL")
    files_base_url = "" if raw_files_base_url is None else raw_files_base_url

    raw_timeout = env.get("WISP_MCP_CONCH_TIMEOUT_SECONDS")
    timeout_seconds = (
        75.0
        if (raw_timeout is None or not raw_timeout.strip())
        else _parse_float(raw_timeout, key="WISP_MCP_CONCH_TIMEOUT_SECONDS")
    )

    raw_caller_app = env.get("WISP_MCP_CONCH_CALLER_APP")
    caller_app = "wisp" if (raw_caller_app is None or raw_caller_app == "") else raw_caller_app

    allow_sensitive = _parse_bool(
        env.get("WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS"),
        key="WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS",
        default=False,
    )

    raw_max_files = env.get("WISP_MCP_CONCH_MAX_OUTPUT_FILES")
    max_output_files = (
        10
        if (raw_max_files is None or not raw_max_files.strip())
        else _parse_int(raw_max_files, key="WISP_MCP_CONCH_MAX_OUTPUT_FILES")
    )

    artifact_auto_convert_enabled = _parse_bool(
        env.get("WISP_ARTIFACT_AUTO_CONVERT_ENABLED"),
        key="WISP_ARTIFACT_AUTO_CONVERT_ENABLED",
        default=False,
    )

    raw_sync_wait = env.get("WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS")
    artifact_convert_sync_wait_seconds = (
        15.0
        if (raw_sync_wait is None or not raw_sync_wait.strip())
        else _parse_float(raw_sync_wait, key="WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS")
    )

    artifact_convert_allow_sensitive = _parse_bool(
        env.get("WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE"),
        key="WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE",
        default=False,
    )

    return McpConchSettings(
        enabled=enabled,
        base_url=base_url,
        files_base_url=files_base_url,
        timeout_seconds=timeout_seconds,
        caller_app=caller_app,
        allow_sensitive_artifacts=allow_sensitive,
        max_output_files=max_output_files,
        artifact_auto_convert_enabled=artifact_auto_convert_enabled,
        artifact_convert_sync_wait_seconds=artifact_convert_sync_wait_seconds,
        artifact_convert_allow_sensitive=artifact_convert_allow_sensitive,
    )
