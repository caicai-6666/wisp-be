"""agent-core 模型与 Token 计数装配（严格维持 Models.embedding=None 与 hy-memory 互斥）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agent_core import (
    ChatProvider,
    DASHSCOPE_PROFILE,
    DEEPSEEK_PROFILE,
    ENTRANCE_PROFILE,
    GenerationSettings,
    Models,
    OpenAIChatClient,
    OpenAIChatSettings,
    SILICONFLOW_PROFILE,
    STANDARD_OPENAI_PROFILE,
    gateway_counter,
    local_token_counter,
)

from app.config.entrance import validate_and_load_http_entrance_pass
from app.config.llm import LLMProfileName, LLMSettings

_PROFILE_MAP: dict[LLMProfileName, Any] = {
    "entrance": ENTRANCE_PROFILE,
    "standard_openai": STANDARD_OPENAI_PROFILE,
    "dashscope": DASHSCOPE_PROFILE,
    "deepseek": DEEPSEEK_PROFILE,
    "siliconflow": SILICONFLOW_PROFILE,
}


def build_agent_models(
    llm_settings: LLMSettings,
    *,
    chat_provider: ChatProvider | None = None,
    count_tokens: Callable[..., Any] | None = None,
) -> Models | None:
    """构建 agent-core Models；未配置在线模型且未注入假 provider 时返回 None（不阻断 /health 启动）。"""
    if chat_provider is not None:
        counter = count_tokens if count_tokens is not None else local_token_counter()
        # 严格保持 embedding=None，与 hy-memory 长期记忆互斥。
        return Models(daily=chat_provider, embedding=None, count_tokens=counter)

    if not llm_settings.is_configured:
        return None

    if llm_settings.entrance_pass_file:
        base_url, api_key = validate_and_load_http_entrance_pass(llm_settings.entrance_pass_file)
    else:
        base_url, api_key = llm_settings.base_url, llm_settings.api_key

    profile = _PROFILE_MAP[llm_settings.profile]
    chat_settings = OpenAIChatSettings(
        base_url=base_url,  # type: ignore[arg-type]
        model=llm_settings.model_name,
        profile=profile,
        api_key=api_key,
        timeout_seconds=llm_settings.timeout_seconds,
        context_window_tokens=llm_settings.context_window_tokens,
        generation=GenerationSettings(max_completion_tokens=llm_settings.max_completion_tokens),
    )
    client = OpenAIChatClient(chat_settings)
    if count_tokens is not None:
        counter = count_tokens
    elif llm_settings.token_counter_mode == "gateway":
        counter = gateway_counter(chat_settings)
    else:
        counter = local_token_counter()
    return Models(daily=client, embedding=None, count_tokens=counter)
