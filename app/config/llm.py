"""主对话 LLM 与 Token 计数配置（复用 agent-core OpenAIChatClient / OpenAIChatSettings）。"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from .env import load_raw_env

LLMProfileName = Literal["entrance", "standard_openai", "dashscope", "deepseek", "siliconflow"]
TokenCounterMode = Literal["local", "gateway"]

_VALID_PROFILES = frozenset({"entrance", "standard_openai", "dashscope", "deepseek", "siliconflow"})
_VALID_COUNTER_MODES = frozenset({"local", "gateway"})


class LLMSettings(BaseModel):
    """强类型 LLM_* 配置，密钥严格使用 SecretStr 并排除出序列化输出。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    base_url: str = Field(default="")
    api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    model_name: str = Field(default="")
    profile: LLMProfileName = Field(default="entrance")
    token_counter_mode: TokenCounterMode = Field(default="local")
    timeout_seconds: float = Field(default=120.0, gt=0)
    context_window_tokens: int = Field(default=131072, gt=0)

    @property
    def is_configured(self) -> bool:
        """判断是否已配置在线模型服务地址与模型名。"""
        return bool(self.base_url and self.model_name)


def load_llm_settings(env_file: str | Path | None = None) -> LLMSettings:
    """从 .env 与进程环境变量加载 LLM_* 配置。"""
    env = load_raw_env(env_file)
    raw_profile = (env.get("LLM_PROFILE") or "entrance").strip().lower()
    if raw_profile not in _VALID_PROFILES:
        raise ValueError(f"非法 LLM_PROFILE：{raw_profile}")
    raw_counter = (env.get("LLM_TOKEN_COUNTER_MODE") or "local").strip().lower()
    if raw_counter not in _VALID_COUNTER_MODES:
        raise ValueError(f"非法 LLM_TOKEN_COUNTER_MODE：{raw_counter}")
    return LLMSettings(
        base_url=(env.get("LLM_BASE_URL") or "").strip(),
        api_key=SecretStr(env.get("LLM_API_KEY") or ""),
        model_name=(env.get("LLM_MODEL_NAME") or "").strip(),
        profile=raw_profile,  # type: ignore[arg-type]
        token_counter_mode=raw_counter,  # type: ignore[arg-type]
        timeout_seconds=float(env.get("LLM_TIMEOUT_SECONDS") or 120.0),
        context_window_tokens=int(env.get("LLM_CONTEXT_WINDOW_TOKENS") or 131072),
    )
