"""应用基础运行配置。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from .api import normalize_api_prefix
from .env import PROJECT_ROOT, load_raw_env


class AppSettings(BaseModel):
    """对齐 .env.example 基础运行与认证段。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(default="wisp-be", min_length=1)
    env: str = Field(default="development", min_length=1)
    host: str = Field(default="0.0.0.0", min_length=1)
    port: int = Field(default=10000, ge=1, le=65535)
    path_prefix: str = Field(default="/artisan-engine/wisp/api")
    log_level: str = Field(default="INFO", min_length=1)
    data_dir: Path = Field(default=PROJECT_ROOT / "data")
    auth_secret_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    access_token_expire_minutes: int = Field(default=60, ge=1)


def _resolve_data_dir(raw_path: str | None) -> Path:
    value = (raw_path or "./data").strip()
    path = Path(value)
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


def load_app_settings(env_file: str | Path | None = None) -> AppSettings:
    """从 .env 与进程环境变量加载基础应用配置。"""
    env = load_raw_env(env_file)
    return AppSettings(
        name=env.get("APP_NAME") or "wisp-be",
        env=env.get("APP_ENV") or "development",
        host=env.get("APP_HOST") or "0.0.0.0",
        port=int(env.get("APP_PORT") or 10000),
        path_prefix=normalize_api_prefix(env.get("APP_PATH_PREFIX")),
        log_level=(env.get("LOG_LEVEL") or "INFO").upper(),
        data_dir=_resolve_data_dir(env.get("DATA_DIR")),
        auth_secret_key=SecretStr(env.get("AUTH_SECRET_KEY") or ""),
        access_token_expire_minutes=int(env.get("ACCESS_TOKEN_EXPIRE_MINUTES") or 60),
    )
