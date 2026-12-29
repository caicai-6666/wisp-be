"""agent-core 内置工具（workspace_*、hy-memory）通用 Schema 增强包装。"""

from __future__ import annotations

from typing import Literal

from agent_core import RegisteredTool
from agent_core.agent import build_builtin_registrations
from agent_core.hy_memory import HyMemoryService, build_hy_memory_tools

from .common import enrich_registered_tool

WORKSPACE_TOOL_NAMES: frozenset[str] = frozenset({"workspace_add", "workspace_replace", "workspace_delete"})

WORKSPACE_ITEM_DESCRIPTIONS: dict[str, str] = {
    "$defs.ExplorationResult.information_ids": "结论引用的单个已有已知信息 ID。",
    "$defs.WorkspaceExploredDirection.information_ids": "结论引用的单个已有已知信息 ID。",
    "value.anyOf[1]": "替换目标列表时的单个已有已知信息 ID。",
}

HY_MEMORY_ITEM_DESCRIPTIONS: dict[str, str] = {
    "tags": "单条简短关键词标签文本。",
    "run_ids": "单条已完成工作轮次句柄 run_id。",
}


def build_enriched_workspace_tools() -> tuple[RegisteredTool, ...]:
    """以宿主侧公开扩展包装内置 workspace_* 工具，补全数组 items 描述。"""
    return tuple(
        enrich_registered_tool(tool, WORKSPACE_ITEM_DESCRIPTIONS)
        for tool in build_builtin_registrations()
        if tool.name in WORKSPACE_TOOL_NAMES
    )


def build_enriched_hy_memory_tools(
    user_memory: HyMemoryService,
    *,
    preset: Literal["full", "readonly"] = "full",
    allow_current_turn_archive: bool | None = None,
) -> tuple[RegisteredTool, ...]:
    """以宿主侧公开扩展包装 hy-memory 工具，补全数组 items 描述。"""
    if allow_current_turn_archive is None:
        raw_tools = build_hy_memory_tools(user_memory, preset=preset)
    else:
        raw_tools = build_hy_memory_tools(
            user_memory,
            preset=preset,
            allow_current_turn_archive=allow_current_turn_archive,
        )
    return tuple(enrich_registered_tool(tool, HY_MEMORY_ITEM_DESCRIPTIONS) for tool in raw_tools)
