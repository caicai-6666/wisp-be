"""MySQL 8.4 分项连接配置。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from .env import load_raw_env


class MySQLSettings(BaseModel):
    """强类型分项 MYSQL_* 配置，密码使用 SecretStr 防止日志或序列化泄露。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    host: str = Field(default="127.0.0.1", min_length=1)
    port: int = Field(default=10306, ge=1, le=65535)
    database: str = Field(default="wisp", min_length=1)
    user: str = Field(default="wisp", min_length=1)
    password: SecretStr = Field(default=SecretStr(""), exclude=True)
    connect_timeout_seconds: int = Field(default=5, ge=1, le=120)
    operation_timeout_seconds: int = Field(default=10, ge=1, le=300)


def load_mysql_settings(env_file: str | Path | None = None) -> MySQLSettings:
    """从 .env 与进程环境变量加载分项 MySQL 配置。"""
    env = load_raw_env(env_file)
    return MySQLSettings(
        host=env.get("MYSQL_HOST") or "127.0.0.1",
        port=int(env.get("MYSQL_PORT") or 10306),
        database=env.get("MYSQL_DATABASE") or "wisp",
        user=env.get("MYSQL_USER") or "wisp",
        password=SecretStr(env.get("MYSQL_PASSWORD") or ""),
        connect_timeout_seconds=int(env.get("MYSQL_CONNECT_TIMEOUT_SECONDS") or 5),
        operation_timeout_seconds=int(env.get("MYSQL_OPERATION_TIMEOUT_SECONDS") or 10),
    )
