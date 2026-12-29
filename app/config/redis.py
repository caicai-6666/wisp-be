"""Redis 7 连接配置（用于统一 7 天滑动会话、PIN 防爆破限流与语音 WS 一次性票据）。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

from .env import load_raw_env


class RedisSettings(BaseModel):
    """强类型分项 REDIS_* 配置，密码使用 SecretStr 防止日志或序列化泄露。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    host: str = Field(default="127.0.0.1", min_length=1)
    port: int = Field(default=10379, ge=1, le=65535)
    db: int = Field(default=0, ge=0, le=15)
    password: SecretStr = Field(default=SecretStr(""), exclude=True)
    key_prefix: str = Field(default="wisp", min_length=1)
    connect_timeout_seconds: int = Field(default=5, ge=1, le=120)
    socket_timeout_seconds: int = Field(default=5, ge=1, le=120)

    @field_validator("key_prefix")
    @classmethod
    def _normalize_prefix(cls, value: str) -> str:
        cleaned = value.strip().rstrip(":")
        if not cleaned:
            raise ValueError("REDIS_KEY_PREFIX 不能为空。")
        return cleaned


def load_redis_settings(env_file: str | Path | None = None) -> RedisSettings:
    """从 .env 与进程环境变量加载 Redis 配置。"""
    env = load_raw_env(env_file)
    return RedisSettings(
        host=(env.get("REDIS_HOST") or "127.0.0.1").strip(),
        port=int(env.get("REDIS_PORT") or 10379),
        db=int(env.get("REDIS_DB") or 0),
        password=SecretStr(env.get("REDIS_PASSWORD") or ""),
        key_prefix=env.get("REDIS_KEY_PREFIX") or "wisp",
        connect_timeout_seconds=int(env.get("REDIS_CONNECT_TIMEOUT_SECONDS") or 5),
        socket_timeout_seconds=int(env.get("REDIS_SOCKET_TIMEOUT_SECONDS") or 5),
    )
