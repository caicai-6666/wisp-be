"""可插拔认证与 7 天滑动续期会话配置（含可信代理 CIDR 与钉钉/飞书预留项）。"""

from __future__ import annotations

import ipaddress
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

from .env import load_raw_env

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})


def _parse_bool(raw: str | None, *, default: bool = False) -> bool:
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in _TRUE_VALUES


def _parse_csv(raw: str | None, *, lower: bool = False) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return ()
    items: list[str] = []
    for part in raw.split(","):
        cleaned = part.strip()
        if lower:
            cleaned = cleaned.lower()
        if cleaned and cleaned not in items:
            items.append(cleaned)
    return tuple(items)


class AuthSettings(BaseModel):
    """统一管理会话 TTL、启用的认证适配器、PIN 限流阈值、可信代理与钉钉/飞书预留凭据。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    session_ttl_seconds: int = Field(default=604800, ge=60)
    enabled_providers: tuple[str, ...] = Field(default=("web_pin",))
    pin_max_attempts: int = Field(default=5, ge=1, le=100)
    pin_lockout_seconds: int = Field(default=900, ge=1, le=86400)
    pin_global_max_attempts: int = Field(default=0, ge=0, le=100000)
    trusted_proxy_cidrs: tuple[str, ...] = Field(default=())

    dingtalk_enabled: bool = Field(default=False)
    dingtalk_corp_id: str = Field(default="")
    dingtalk_app_key: str = Field(default="")
    dingtalk_app_secret: SecretStr = Field(default=SecretStr(""), exclude=True)

    feishu_enabled: bool = Field(default=False)
    feishu_app_id: str = Field(default="")
    feishu_app_secret: SecretStr = Field(default=SecretStr(""), exclude=True)

    @field_validator("trusted_proxy_cidrs")
    @classmethod
    def _validate_trusted_proxy_cidrs(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        normalized: list[str] = []
        for item in values:
            cleaned = item.strip()
            if not cleaned:
                continue
            net = ipaddress.ip_network(cleaned, strict=False)
            text = str(net)
            if text not in normalized:
                normalized.append(text)
        return tuple(normalized)


def load_auth_settings(env_file: str | Path | None = None) -> AuthSettings:
    """从 .env 与进程环境变量加载可插拔认证配置。"""
    env = load_raw_env(env_file)
    providers = _parse_csv(env.get("AUTH_PROVIDERS"), lower=True)
    return AuthSettings(
        session_ttl_seconds=int(env.get("AUTH_SESSION_TTL_SECONDS") or 604800),
        enabled_providers=providers or ("web_pin",),
        pin_max_attempts=int(env.get("AUTH_PIN_MAX_ATTEMPTS") or 5),
        pin_lockout_seconds=int(env.get("AUTH_PIN_LOCKOUT_SECONDS") or 900),
        pin_global_max_attempts=int(env.get("AUTH_PIN_GLOBAL_MAX_ATTEMPTS") or 0),
        trusted_proxy_cidrs=_parse_csv(env.get("AUTH_TRUSTED_PROXY_CIDRS")),
        dingtalk_enabled=_parse_bool(env.get("DINGTALK_ENABLED"), default=False),
        dingtalk_corp_id=(env.get("DINGTALK_CORP_ID") or "").strip(),
        dingtalk_app_key=(env.get("DINGTALK_APP_KEY") or "").strip(),
        dingtalk_app_secret=SecretStr(env.get("DINGTALK_APP_SECRET") or ""),
        feishu_enabled=_parse_bool(env.get("FEISHU_ENABLED"), default=False),
        feishu_app_id=(env.get("FEISHU_APP_ID") or "").strip(),
        feishu_app_secret=SecretStr(env.get("FEISHU_APP_SECRET") or ""),
    )
