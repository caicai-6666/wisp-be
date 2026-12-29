"""主对话 LLM 与 Token 计数配置（复用 agent-core OpenAIChatClient / OpenAIChatSettings）。"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator

from .entrance import (
    normalize_optional_path,
    resolve_module_pass_file,
    validate_and_load_http_entrance_pass,
)
from .env import load_raw_env

LLMProfileName = Literal["entrance", "standard_openai", "dashscope", "deepseek", "siliconflow"]
TokenCounterMode = Literal["local", "gateway"]

_VALID_PROFILES = frozenset({"entrance", "standard_openai", "dashscope", "deepseek", "siliconflow"})
_VALID_COUNTER_MODES = frozenset({"local", "gateway"})
_ENTRANCE_MAX_COMPLETION_TOKENS = 16000
_ENTRANCE_ALLOWED_MODEL = "deepseek-flash"


class LLMSettings(BaseModel):
    """强类型 LLM_* 配置，密钥严格使用 SecretStr 并排除出序列化输出。"""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    entrance_pass_file: str = Field(default="")
    base_url: str = Field(default="")
    api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    model_name: str = Field(default="")
    profile: LLMProfileName = Field(default="entrance")
    token_counter_mode: TokenCounterMode = Field(default="local")
    timeout_seconds: float = Field(default=120.0, gt=0)
    context_window_tokens: int = Field(default=1_000_000, gt=8192)
    max_completion_tokens: int = Field(default=_ENTRANCE_MAX_COMPLETION_TOKENS, gt=0)

    @field_validator("entrance_pass_file", mode="before")
    @classmethod
    def _expand_pass_file(cls, value: object) -> str:
        return normalize_optional_path(value if isinstance(value, str) else None)

    @model_validator(mode="after")
    def _validate_llm_settings(self) -> "LLMSettings":
        if self.entrance_pass_file and (
            self.base_url.strip() or self.api_key.get_secret_value().strip()
        ):
            raise ValueError(
                "LLM 通行证文件与显式 LLM_BASE_URL / LLM_API_KEY 互斥，请仅配置一种凭据源。"
            )
        if self.entrance_pass_file and self.profile != "entrance":
            raise ValueError("配置通行证文件时 LLM_PROFILE 必须为 entrance。")
        if (self.profile == "entrance" or self.entrance_pass_file) and self.model_name != "":
            if self.model_name != _ENTRANCE_ALLOWED_MODEL:
                raise ValueError("Entrance 主对话仅放行单模型 deepseek-flash。")
        if self.max_completion_tokens >= self.context_window_tokens:
            raise ValueError("LLM_MAX_COMPLETION_TOKENS 必须严格小于 LLM_CONTEXT_WINDOW_TOKENS。")
        if self.profile == "entrance" and not (1 <= self.max_completion_tokens <= _ENTRANCE_MAX_COMPLETION_TOKENS):
            raise ValueError(
                f"LLM_PROFILE=entrance 时 LLM_MAX_COMPLETION_TOKENS 必须在 1~{_ENTRANCE_MAX_COMPLETION_TOKENS} 之间。"
            )
        return self

    @property
    def is_configured(self) -> bool:
        """判断是否已配置在线模型服务地址（或通行证文件）与模型名。"""
        return bool((self.base_url or self.entrance_pass_file) and self.model_name)


def load_llm_settings(env_file: str | Path | None = None) -> LLMSettings:
    """从 .env 与进程环境变量加载 LLM_* 配置。"""
    env = load_raw_env(env_file)
    raw_profile = (env.get("LLM_PROFILE") or "entrance").strip().lower()
    if raw_profile not in _VALID_PROFILES:
        raise ValueError(f"非法 LLM_PROFILE：{raw_profile}")
    raw_counter = (env.get("LLM_TOKEN_COUNTER_MODE") or "local").strip().lower()
    if raw_counter not in _VALID_COUNTER_MODES:
        raise ValueError(f"非法 LLM_TOKEN_COUNTER_MODE：{raw_counter}")
    raw_window = (env.get("LLM_CONTEXT_WINDOW_TOKENS") or "").strip()
    raw_max_completion = (env.get("LLM_MAX_COMPLETION_TOKENS") or "").strip()
    pass_file = resolve_module_pass_file(env, module_key="LLM_ENTRANCE_PASS_FILE")
    settings = LLMSettings(
        entrance_pass_file=pass_file,
        base_url=(env.get("LLM_BASE_URL") or "").strip(),
        api_key=SecretStr(env.get("LLM_API_KEY") or ""),
        model_name=(env.get("LLM_MODEL_NAME") or "").strip(),
        profile=raw_profile,  # type: ignore[arg-type]
        token_counter_mode=raw_counter,  # type: ignore[arg-type]
        timeout_seconds=float(env.get("LLM_TIMEOUT_SECONDS") or 120.0),
        context_window_tokens=int(raw_window) if raw_window else 1_000_000,
        max_completion_tokens=int(raw_max_completion) if raw_max_completion else _ENTRANCE_MAX_COMPLETION_TOKENS,
    )
    if settings.entrance_pass_file:
        # 启动期早校验通行证文件权限与格式，但不将私有网关地址回填进 settings 字段。
        validate_and_load_http_entrance_pass(settings.entrance_pass_file)
    return settings
