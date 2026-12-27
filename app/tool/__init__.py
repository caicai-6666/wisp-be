"""前台 3 组 8 个业务工具、受限协同评估工具与冻结分身窄写入工具统一导出。"""

from __future__ import annotations

from agent_core import RegisteredTool

from app.service.artifact import ArtifactService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService

from .common import (
    FORBIDDEN_MODEL_SCHEMA_FIELDS,
    SchemaEnrichedRegisteredTool,
    enrich_registered_tool,
    validate_tool_definitions,
    validate_tool_schemas,
)
from .guidance import build_leave_guidance_note_tool
from .notes import build_group1_tools
from .recall import build_recall_my_context_tool
from .relay import build_group2_tools, build_resolve_relay_tool


def build_foreground_wisp_tools(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
    relay_service: RelayService,
    max_hops: int,
) -> tuple[RegisteredTool, ...]:
    """严格构建前台个人 Wisp 全部 3 组 8 个业务工具（不含 leave_guidance_note）。"""
    group1 = build_group1_tools(
        owner_employee_id=owner_employee_id,
        work_note_service=work_note_service,
        artifact_service=artifact_service,
    )
    group2 = build_group2_tools(
        owner_employee_id=owner_employee_id,
        relay_service=relay_service,
        max_hops=max_hops,
    )
    group3 = (
        build_recall_my_context_tool(
            owner_employee_id=owner_employee_id,
            work_note_service=work_note_service,
            artifact_service=artifact_service,
            relay_service=relay_service,
            restricted_shareable_only=False,
        ),
    )
    tools = (*group1, *group2, *group3)
    assert len(tools) == 8, f"预期 8 个前台业务工具，实际 {len(tools)}"
    return tools


def build_restricted_relay_eval_tools(
    *,
    owner_employee_id: str,
    relay_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
    relay_service: RelayService,
) -> tuple[RegisteredTool, ...]:
    """构建方案 A 受限评估视图工具（仅受限 recall_my_context 与绑定 relay_id 的 resolve_relay）。"""
    return (
        build_recall_my_context_tool(
            owner_employee_id=owner_employee_id,
            work_note_service=work_note_service,
            artifact_service=artifact_service,
            relay_service=relay_service,
            restricted_shareable_only=True,
        ),
        build_resolve_relay_tool(
            owner_employee_id=owner_employee_id,
            relay_service=relay_service,
            restricted_relay_id=relay_id,
        ),
    )


__all__ = [
    "FORBIDDEN_MODEL_SCHEMA_FIELDS",
    "SchemaEnrichedRegisteredTool",
    "build_foreground_wisp_tools",
    "build_leave_guidance_note_tool",
    "build_restricted_relay_eval_tools",
    "enrich_registered_tool",
    "validate_tool_definitions",
    "validate_tool_schemas",
]
