"""配置模块统一导出。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from .api import API_PREFIX, APPLICATION_PREFIX, DEFAULT_API_PREFIX, normalize_api_prefix, resolve_api_prefix
from .app import AppSettings, load_app_settings
from .auth import AuthSettings, load_auth_settings
from .database import MySQLSettings, load_mysql_settings
from .entrance import (
    normalize_optional_path,
    resolve_module_pass_file,
    validate_and_load_http_entrance_pass,
    validate_voice_entrance_pass,
)
from .env import DEFAULT_ENV_FILE, PROJECT_ROOT, load_raw_env
from .llm import LLMProfileName, LLMSettings, TokenCounterMode, load_llm_settings
from .mcp_conch import McpConchSettings, load_mcp_conch_settings
from .redis import RedisSettings, load_redis_settings
from .relay_miner import RelayMinerSettings, load_relay_miner_settings
from .temporal import TemporalSettings, load_temporal_settings
from .voice import VoiceSettings, load_voice_settings
from .wisp import (
    HyMemoryLLMProtocol,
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
    redis: RedisSettings = Field(default_factory=RedisSettings)
    auth: AuthSettings = Field(default_factory=AuthSettings)
    wisp: WispPolicySettings
    hy_memory: HyMemorySettings
    llm: LLMSettings
    voice: VoiceSettings = Field(default_factory=VoiceSettings)
    temporal: TemporalSettings = Field(default_factory=TemporalSettings)
    relay_miner: RelayMinerSettings = Field(default_factory=RelayMinerSettings)
    mcp_conch: McpConchSettings = Field(default_factory=McpConchSettings)


def load_settings(env_file: str | Path | None = None) -> Settings:
    """统一加载全部配置段。"""
    return Settings(
        app=load_app_settings(env_file),
        mysql=load_mysql_settings(env_file),
        redis=load_redis_settings(env_file),
        auth=load_auth_settings(env_file),
        wisp=load_wisp_policy_settings(env_file),
        hy_memory=load_hy_memory_settings(env_file),
        llm=load_llm_settings(env_file),
        voice=load_voice_settings(env_file),
        temporal=load_temporal_settings(env_file),
        relay_miner=load_relay_miner_settings(env_file),
        mcp_conch=load_mcp_conch_settings(env_file),
    )


__all__ = [
    "API_PREFIX",
    "APPLICATION_PREFIX",
    "AppSettings",
    "AuthSettings",
    "DEFAULT_API_PREFIX",
    "DEFAULT_ENV_FILE",
    "HyMemoryLLMProtocol",
    "HyMemorySettings",
    "LLMProfileName",
    "LLMSettings",
    "McpConchSettings",
    "MySQLSettings",
    "PROJECT_ROOT",
    "RedisSettings",
    "RelayMinerSettings",
    "Settings",
    "TemporalSettings",
    "TokenCounterMode",
    "VoiceSettings",
    "WispPolicySettings",
    "load_app_settings",
    "load_auth_settings",
    "load_hy_memory_settings",
    "load_llm_settings",
    "load_mcp_conch_settings",
    "load_mysql_settings",
    "load_raw_env",
    "load_redis_settings",
    "load_relay_miner_settings",
    "load_settings",
    "load_temporal_settings",
    "load_voice_settings",
    "load_wisp_policy_settings",
    "normalize_api_prefix",
    "normalize_optional_path",
    "resolve_api_prefix",
    "resolve_module_pass_file",
    "validate_and_load_http_entrance_pass",
    "validate_voice_entrance_pass",
]
