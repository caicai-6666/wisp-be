"""无状态四档思考强度模型与 agent-core 档位映射（后端零落库）。"""

from __future__ import annotations

from typing import Literal

ThinkingEffortLevel = Literal["none", "low", "medium", "high"]
AgentCoreThinkingEffort = Literal["none", "low", "medium", "xhigh"]

DEFAULT_THINKING_EFFORT: ThinkingEffortLevel = "none"
VALID_THINKING_EFFORTS: frozenset[str] = frozenset({"none", "low", "medium", "high"})

_TO_AGENT_CORE_EFFORT: dict[ThinkingEffortLevel, AgentCoreThinkingEffort] = {
    "none": "none",
    "low": "low",
    "medium": "medium",
    "high": "xhigh",
}


def map_thinking_effort_to_agent_core(level: ThinkingEffortLevel) -> AgentCoreThinkingEffort:
    """将对外四档思考强度映射为 agent-core 档位（none 关闭思考 -> enable_thinking: false；low/medium/high 开启思考）。"""
    if level not in _TO_AGENT_CORE_EFFORT:
        raise ValueError(f"非法思考强度档位：{level!r}")
    return _TO_AGENT_CORE_EFFORT[level]
