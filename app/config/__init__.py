"""配置模块统一导出。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from .api import API_PREFIX, APPLICATION_PREFIX, DEFAULT_API_PREFIX, normalize_api_prefix, resolve_api_prefix
from .app import AppSettings, load_app_settings
from .database import MySQLSettings, load_mysql_settings
from .env import DEFAULT_ENV_FILE, PROJECT_ROOT, load_raw_env
from .llm import LLMProfileName, LLMSettings, TokenCounterMode, load_llm_settings
from .voice import VoiceSettings, load_voice_settings
from .wisp import (
    HyMemorySettings,
    WispPolicySettings,
    load_hy_memory_settings,
    load_wisp_policy_settings,
)


class Settings(BaseModel):
    """聚合应用全部强类型配置。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    app: AppSettings
    mysql: MySQLSettings
    wisp: WispPolicySettings
    hy_memory: HyMemorySettings
    llm: LLMSettings
    voice: VoiceSettings = Field(default_factory=VoiceSettings)


def load_settings(env_file: str | Path | None = None) -> Settings:
    """统一加载全部配置段。"""
    return Settings(
        app=load_app_settings(env_file),
        mysql=load_mysql_settings(env_file),
        wisp=load_wisp_policy_settings(env_file),
        hy_memory=load_hy_memory_settings(env_file),
        llm=load_llm_settings(env_file),
        voice=load_voice_settings(env_file),
    )


__all__ = [
    "API_PREFIX",
    "APPLICATION_PREFIX",
    "AppSettings",
    "DEFAULT_API_PREFIX",
    "DEFAULT_ENV_FILE",
    "HyMemorySettings",
    "LLMProfileName",
    "LLMSettings",
    "MySQLSettings",
    "PROJECT_ROOT",
    "Settings",
    "TokenCounterMode",
    "VoiceSettings",
    "WispPolicySettings",
    "load_app_settings",
    "load_hy_memory_settings",
    "load_llm_settings",
    "load_mysql_settings",
    "load_raw_env",
    "load_settings",
    "load_voice_settings",
    "load_wisp_policy_settings",
    "normalize_api_prefix",
    "resolve_api_prefix",
]
