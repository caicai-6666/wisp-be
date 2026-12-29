"""前台个人 Wisp 自定义 finish_task：保持 content 首字段保流式 TTS，后置可选 2 原子文件信号（request_upload / show_artifact）。"""

from __future__ import annotations

from datetime import timezone
from typing import Annotated, Any, Literal, Union

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.base.finish_task import OutputArguments, render_finish_feedback
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS
from agent_core.core.tool.runtime_context import current_tool_runtime
from pydantic import BaseModel, ConfigDict, Field

from app.model import ensure_uuid_v4, new_uuid_v4
from app.repository.employee import EmployeeRepository
from app.service.artifact import ArtifactService
from app.service.client_events import ClientEventHub
from app.service.errors import BusinessPolicyError, InvalidInputError
from app.tool.common import (
    compact_nested_json_schema,
    compact_tool_json_schema,
    current_source_task_id,
    error_execution,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
)

AcceptFileCategory = Literal["pdf", "image", "doc", "sheet", "text", "any"]

_WISP_FINISH_RETRY_GUIDANCE = (
    "请把口语或回复正文 content 放在首位；仅确需弹出上传或查看文件卡片时传合规的 ui_action"
    "（仅支持 request_upload 或 show_artifact，确保 artifact_id 真实可访问）；"
    "日常纯聊、笔记、协同及后台业务通知请将 ui_action 设为 null。"
)


class RequestUploadUiAction(BaseModel):
    """引导主人上传文件。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    type: Literal["request_upload"] = Field(description="固定 request_upload。")
    title: str = Field(min_length=1, max_length=60, description="卡片标题。")
    hint: str = Field(default="", max_length=160, description="可选说明。")
    accept_types: list[Annotated[AcceptFileCategory, Field(description="允许类型。")]] = Field(
        default_factory=list, max_length=6, description="允许文件类型。"
    )


class ShowArtifactUiAction(BaseModel):
    """展示可访问原件卡。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    type: Literal["show_artifact"] = Field(description="固定 show_artifact。")
    artifact_id: str = Field(min_length=36, max_length=36, description="原件 UUID。")
    focus_note: str = Field(default="", max_length=160, description="可选聚焦提示。")


WispUiActionInput = Annotated[
    Union[RequestUploadUiAction, ShowArtifactUiAction],
    Field(discriminator="type"),
]


class WispFinishTaskArguments(OutputArguments):
    """当你需要向主人交付本轮最终答复并结束任务时，使用这个工具。先输出口语或正文 content，仅确需上传或查看文件卡时附 ui_action（request_upload 或 show_artifact）；其余对话与后台通知须置 null。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    # 切勿在此处重声明 content，以继承 OutputArguments 并确保 content 始终为 JSON Schema 首字段。
    ui_action: WispUiActionInput | None = Field(
        default=None,
        description="可选文件卡片信号；非文件场景省略或传 null。",
    )


def _current_task_source_if_bound() -> str | None:
    try:
        rt = current_tool_runtime()
        journal = getattr(rt, "journal", None)
        task = getattr(journal, "task", None)
        src = getattr(task, "source", None)
        return str(src) if src is not None else None
    except (LookupError, RuntimeError):
        return None


def _render_wisp_finish_feedback(
    arguments: WispFinishTaskArguments,
    execution: ToolExecution,
    context: object,
) -> ToolExecution:
    if execution.result.status == "succeeded":
        return render_finish_feedback(arguments, execution, context)
    if execution.result.content.text is None:
        data = execution.result.tool_result
        if isinstance(data, dict) and "reason" in data and "required_action" in data:
            return render_finish_feedback(arguments, execution, context)
        return render_error_feedback("结束任务", execution)
    return execution


def build_wisp_finish_task_tool(
    *,
    owner_employee_id: str,
    employee_repo: EmployeeRepository,
    artifact_service: ArtifactService,
    client_event_hub: ClientEventHub | None,
    path_prefix: str = "/artisan-engine/wisp/api",
) -> RegisteredTool:
    """构建前台主 Wisp 专用自定义 finish_task（仅 2 原子文件信号，权威提交后通过 after_commit 下发 ui.surface）。"""
    normalized_prefix = path_prefix.rstrip("/")

    async def exec_finish_task(arguments: WispFinishTaskArguments) -> ToolExecution:
        action = arguments.ui_action
        if action is None:
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={"status": "finished", "ui_action": None},
                )
            )

        task_source = _current_task_source_if_bound()
        if task_source is not None and task_source != "user":
            return error_execution(
                BusinessPolicyError(
                    "ui_action_forbidden_for_source",
                    "后台业务任务严禁弹出端侧卡片，请将 ui_action 设为 null 后重新调用 finish_task。",
                ),
                required_action="请将 ui_action 设为 null 后重新调用 finish_task 结束本轮任务。",
                guidance_kind="invalid_action",
            )

        try:
            enriched_payload: dict[str, Any]
            if isinstance(action, RequestUploadUiAction):
                dedup_types = list(dict.fromkeys(action.accept_types)) or ["any"]
                enriched_payload = {
                    "title": sanitize_inline(action.title, max_len=60) or "上传文件",
                    "hint": sanitize_inline(action.hint, max_len=160),
                    "default_visibility": "private",
                    "accept_types": dedup_types,
                }
            elif isinstance(action, ShowArtifactUiAction):
                aid = ensure_uuid_v4(action.artifact_id, field_name="artifact_id")
                rec = await artifact_service.get_accessible_artifact(owner_employee_id, artifact_id=aid)
                owner_name = rec.owner_display_name
                owner_dept = rec.owner_department
                if not owner_name:
                    owner_emp = await employee_repo.get_by_id(rec.employee_id)
                    owner_name = owner_emp.display_name if owner_emp is not None else rec.employee_id
                    owner_dept = owner_dept or (owner_emp.department if owner_emp is not None else "")
                download_url = f"{normalized_prefix}/artifacts/{rec.artifact_id}/download"
                enriched_payload = {
                    "artifact_id": rec.artifact_id,
                    "filename": rec.filename,
                    "mime_type": rec.mime_type,
                    "size_bytes": rec.size_bytes,
                    "visibility": rec.visibility,
                    "sensitivity_level": rec.sensitivity_level,
                    "owner_employee_id": rec.employee_id,
                    "owner_display_name": owner_name,
                    "owner_department": owner_dept,
                    "is_owner": rec.employee_id == owner_employee_id,
                    "updated_at": rec.updated_at.astimezone(timezone.utc).isoformat(),
                    "focus_note": sanitize_inline(action.focus_note, max_len=160),
                    "download_url": download_url,
                    "preview_url": f"{download_url}?disposition=inline",
                }
            else:  # pragma: no cover - 判别联合穷举保护
                raise InvalidInputError("invalid_ui_action", "不支持的端侧弹卡类型。")
        except Exception as exc:
            return error_execution(exc)

        surface_id = new_uuid_v4()
        task_id = current_source_task_id()

        def _commit_surface() -> None:
            if client_event_hub is not None:
                client_event_hub.open_surface(
                    owner_employee_id,
                    kind=action.type,
                    payload=enriched_payload,
                    task_id=task_id,
                    source="finish_task",
                    surface_id=surface_id,
                )

        return ToolExecution(
            result=ToolExecutionResult(
                status="succeeded",
                tool_result={
                    "status": "finished",
                    "ui_action_type": action.type,
                    "surface_id": surface_id,
                },
            ),
            after_commit=_commit_surface,
        )

    return RegisteredTool(
        name="finish_task",
        description=tool_description_from_model(WispFinishTaskArguments),
        arguments_model=WispFinishTaskArguments,
        handler=keep_workspace,
        executor=exec_finish_task,
        return_types=("ordinary",),
        output_kind="final",
        progress=DEFAULT_TOOL_PROGRESS,
        retry_guidance=_WISP_FINISH_RETRY_GUIDANCE,
        hooks=(FeedbackOnlyHook(_render_wisp_finish_feedback),),
    )
