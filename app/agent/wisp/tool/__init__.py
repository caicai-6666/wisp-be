"""前台个人 Wisp 专属业务工具统一导出（3 组 16 工具、受限协同评估 3 工具、冻结分身工具与 Forge 双工具）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agent_core import RegisteredTool
from agent_core.core.file.pdf_viewer import PDFViewer

from app.agent.employee_finder import EmployeeFinderRunner
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService

from .conch import ArtisanConchToolArguments, build_artisan_conch_tool
from .finish import (
    RequestUploadUiAction,
    ShowArtifactUiAction,
    WispFinishTaskArguments,
    WispUiActionInput,
    build_wisp_finish_task_tool,
)
from .frozen_avatar import (
    InspectOwnerWorkNoteArguments,
    build_background_guidance_tools,
    build_frozen_avatar_custom_tools,
)
from .guidance import (
    build_leave_guidance_note_tool,
    build_update_guidance_note_tool,
    redact_guidance_display_text,
)
from .notes import build_group1_tools
from .pdf_view import build_artifact_pdf_viewer_and_tool
from .recall import (
    ReadShareableWorkNoteArguments,
    build_read_shareable_work_note_tool,
    build_recall_my_context_tool,
)
from .relay import build_group2_tools, build_resolve_relay_tool
from .user_need import (
    ReportUserNeedToolArguments,
    build_report_user_need_tool,
    sanitize_caller_role,
)


def build_foreground_wisp_tools(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
    relay_service: RelayService,
    max_hops: int,
    employee_finder_runner: EmployeeFinderRunner | None = None,
    employee_repo: EmployeeRepository | None = None,
    relay_repo: RelayRepository | None = None,
    runtime_getter: Callable[[], Any] | None = None,
    on_pdf_viewer_created: Callable[[PDFViewer], None] | None = None,
) -> tuple[RegisteredTool, ...]:
    """严格构建前台个人 Wisp 全部 3 组 16 个业务工具（组一 10 + 组二 5 + 组三 1，不含 leave_guidance_note）。"""
    group1_base = build_group1_tools(
        owner_employee_id=owner_employee_id,
        work_note_service=work_note_service,
        artifact_service=artifact_service,
    )
    pdf_viewer, pdf_view_tool = build_artifact_pdf_viewer_and_tool(
        owner_employee_id=owner_employee_id,
        artifact_service=artifact_service,
    )
    if on_pdf_viewer_created is not None:
        on_pdf_viewer_created(pdf_viewer)
    group1 = (*group1_base, pdf_view_tool)
    group2 = build_group2_tools(
        owner_employee_id=owner_employee_id,
        relay_service=relay_service,
        max_hops=max_hops,
        employee_finder_runner=employee_finder_runner,
        employee_repo=employee_repo,
        relay_repo=relay_repo,
        runtime_getter=runtime_getter,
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
    assert len(tools) == 16, f"预期 16 个前台业务工具，实际 {len(tools)}"
    return tools


def build_restricted_relay_eval_tools(
    *,
    owner_employee_id: str,
    relay_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
    relay_service: RelayService,
) -> tuple[RegisteredTool, ...]:
    """构建方案 A 受限评估视图 3 工具（受限 recall_my_context、read_shareable_work_note、绑定 relay_id 的 resolve_relay）。"""
    return (
        build_recall_my_context_tool(
            owner_employee_id=owner_employee_id,
            work_note_service=work_note_service,
            artifact_service=artifact_service,
            relay_service=relay_service,
            restricted_shareable_only=True,
        ),
        build_read_shareable_work_note_tool(
            owner_employee_id=owner_employee_id,
            work_note_service=work_note_service,
        ),
        build_resolve_relay_tool(
            owner_employee_id=owner_employee_id,
            relay_service=relay_service,
            restricted_relay_id=relay_id,
        ),
    )


__all__ = [
    "ArtisanConchToolArguments",
    "InspectOwnerWorkNoteArguments",
    "ReadShareableWorkNoteArguments",
    "ReportUserNeedToolArguments",
    "RequestUploadUiAction",
    "ShowArtifactUiAction",
    "WispFinishTaskArguments",
    "WispUiActionInput",
    "build_artifact_pdf_viewer_and_tool",
    "build_artisan_conch_tool",
    "build_background_guidance_tools",
    "build_foreground_wisp_tools",
    "build_frozen_avatar_custom_tools",
    "build_leave_guidance_note_tool",
    "build_read_shareable_work_note_tool",
    "build_report_user_need_tool",
    "build_restricted_relay_eval_tools",
    "build_update_guidance_note_tool",
    "build_wisp_finish_task_tool",
    "redact_guidance_display_text",
    "sanitize_caller_role",
]
