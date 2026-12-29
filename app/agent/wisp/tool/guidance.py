"""Guidance Box 相关工具：冻结分身留条 leave_guidance_note 与前台静默进展回写 update_guidance_note。"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS
from pydantic import BaseModel, ConfigDict, Field

from app.model import ensure_uuid_v4
from app.service.errors import BusinessConflictError, BusinessPolicyError, ResourceNotFoundError
from app.service.guidance_note import GuidanceNoteService
from app.tool.common import (
    build_tool_guidance,
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    redact_internal_ids,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

_UPDATE_GUIDANCE_RETRY_GUIDANCE = (
    "请仅传本轮系统提示中真实存在的 [纸条-N] 正整数编号、合法状态（in_progress/done/failed）"
    "与非空简短脱敏说明 note；若无待处理纸条请直接调用 finish_task。"
)


def redact_guidance_display_text(raw: str, *, secret_ids: Sequence[str | None] = ()) -> str:
    """将前台纸条展示、历史进展或静默回写文本中的内部 ID 与任意标准/紧凑 UUID（含紧邻十六进制字符）替换为占位符。"""
    return redact_internal_ids(raw, secret_ids=secret_ids, preserve_newlines=False)


class LeaveGuidanceNoteArguments(BaseModel):
    """当你需要给当前员工留下温和的待跟进小纸条提示（供下次对话自然带出）时，使用这个工具。返回主题、过期时间与生效说明；写入前先调 list_active_guidance_notes 核对队列避免重复，完成后继续核查或调 finish_task 总结答复。禁写内部 ID 或敏感原文，满额失败勿声称已写入。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    topic: str = Field(
        min_length=1,
        max_length=128,
        description="简短主题，如\"核对交接名单\"；禁含内部编号或敏感原文。",
    )
    guidance_text: str = Field(
        min_length=1,
        max_length=1000,
        description="以贴身助手自发帮主人记清、防遗漏的温和备忘视角撰写；禁查岗/后台核实/他人反映等上帝视角、敏感原文、内部 ID 或工程指令。",
    )
    source_summary: str | None = Field(
        default=None,
        max_length=500,
        description="可选脱敏来源说明；省略或 null 表示无来源备注。",
    )
    source_event_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选关联事件 36 位 UUID v4；省略或 null 时沿用当前会话默认绑定事件（无默认则不关联）。",
    )
    idempotency_key: str | None = Field(
        default=None,
        max_length=128,
        description="可选防重键（1~128 字符）；省略或 null 不做自定义去重。",
    )
    ttl_hours: int | None = Field(
        default=168,
        ge=1,
        le=720,
        description="有效小时数（1~720，默认 168）；传 null 表示不过期。",
    )


class UpdateGuidanceNoteArguments(BaseModel):
    """当你需要静默回写本轮 [纸条-N] 的进展、结果或未完成原因时，使用这个工具。返更新结果；随后完成回复调 finish_task。编号须来自本轮提示，勿猜号或向主人提及。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    slot: int = Field(
        ge=1,
        description="[纸条-N] 的正整数 N。",
    )
    status: Literal["in_progress", "done", "failed"] = Field(
        description="in_progress 跟进中/done 已完成/failed 未完成或被拒。",
    )
    note: str = Field(
        min_length=1,
        max_length=500,
        description="脱敏简述(≤500 字，禁含内部编号)。",
    )


def _render_leave_guidance_feedback(
    _arguments: LeaveGuidanceNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("留下小纸条", execution)
    payload = execution.result.tool_result
    return with_feedback(
        execution,
        f"### 已留下分身小纸条\n"
        f"- 主题：{sanitize_inline(str(payload.get('topic') or ''))}\n"
        f"- 过期时间（UTC）：{payload.get('expires_at') or '未设过期'}\n"
        f"- 说明：将在主人下次对话时由前台自然带出，不修改主人对话树本体。",
    )


def _render_update_guidance_feedback(
    _arguments: UpdateGuidanceNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("记录跟进状态", execution)
    payload = execution.result.tool_result
    slot = payload.get("slot")
    if payload.get("updated"):
        return with_feedback(
            execution,
            f"已静默记录 `[纸条-{slot}]` 状态：{payload.get('status')}。",
        )
    return with_feedback(
        execution,
        f"`[纸条-{slot}]` 当前已失效、已结束或版本已变更，无需重复操作。",
    )


def build_leave_guidance_note_tool(
    *,
    owner_employee_id: str,
    guidance_service: GuidanceNoteService,
    default_source_event_id: str | None = None,
    producer_agent: str = "frozen_avatar",
) -> RegisteredTool:
    """构建供冻结分身使用的窄写入工具（不暴露 owner_employee_id，支持自动注入 source_event_id）。"""
    resolved_default_event = (
        ensure_uuid_v4(default_source_event_id, field_name="default_source_event_id")
        if default_source_event_id is not None
        else None
    )

    async def exec_leave_guidance(arguments: LeaveGuidanceNoteArguments) -> ToolExecution:
        try:
            raw_event_id = (arguments.source_event_id or "").strip()
            effective_event_id = (
                ensure_uuid_v4(raw_event_id, field_name="source_event_id")
                if raw_event_id
                else resolved_default_event
            )
            effective_idem_key = (arguments.idempotency_key or "").strip() or None
            expires_at = (
                datetime.now(timezone.utc) + timedelta(hours=arguments.ttl_hours)
                if arguments.ttl_hours is not None
                else None
            )
            record = await guidance_service.leave_note(
                owner_employee_id,
                topic=arguments.topic,
                guidance_text=arguments.guidance_text,
                source_summary=arguments.source_summary,
                source_event_id=effective_event_id,
                idempotency_key=effective_idem_key,
                expires_at=expires_at,
                producer_agent=producer_agent,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "guidance_id": record.guidance_id,
                        "topic": record.topic,
                        "status": record.status,
                        "source_event_id": record.source_event_id,
                        "expires_at": record.expires_at.isoformat() if record.expires_at else None,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return RegisteredTool(
        name="leave_guidance_note",
        description=tool_description_from_model(LeaveGuidanceNoteArguments),
        arguments_model=LeaveGuidanceNoteArguments,
        handler=keep_workspace,
        executor=exec_leave_guidance,
        return_types=("ordinary",),
        hooks=(FeedbackOnlyHook(_render_leave_guidance_feedback),),
    )


def build_update_guidance_note_tool(
    owner_employee_id: str,
    *,
    snapshot_getter: Callable[[], dict[int, tuple[str, int]] | None],
    guidance_service: GuidanceNoteService,
    on_slot_closed: Callable[[str], None] | None = None,
    secret_ids_getter: Callable[[], Sequence[str | None]] | None = None,
) -> RegisteredTool:
    """前台主 Wisp 专用静默回写工具：仅绑定本轮 RequestGuidance 槽位，严格默认进度且对员工零可见。"""

    async def exec_update_guidance(arguments: UpdateGuidanceNoteArguments) -> ToolExecution:
        slot = int(arguments.slot)
        slots_for_turn = snapshot_getter()
        entry = slots_for_turn.get(slot) if slots_for_turn is not None else None
        if entry is None:
            next_step = "仅可传本轮系统提示中实际存在的 [纸条-N] 编号；若无待处理纸条请直接调用 finish_task。"
            return ToolExecution(
                result=ToolExecutionResult(
                    status="failed",
                    failure_mode="correctable",
                    tool_result={
                        "code": "slot_not_found",
                        "updated": False,
                        "reason": f"[纸条-{slot}] 不在本轮可回写列表中。",
                        "next_step": next_step,
                        "slot": slot,
                    },
                    system_guidence=[
                        build_tool_guidance(
                            kind="invalid_action",
                            reason=f"[纸条-{slot}] 不在本轮可回写列表中。",
                            required_action=next_step,
                        )
                    ],
                )
            )

        guidance_id, expected_version = entry
        extra_secrets = tuple(secret_ids_getter()) if secret_ids_getter is not None else ()
        safe_note = (
            redact_guidance_display_text(arguments.note, secret_ids=(guidance_id, *extra_secrets))
            or "已跟进"
        )
        try:
            updated = await guidance_service.update_from_wisp(
                owner_employee_id,
                guidance_id=guidance_id,
                expected_version=expected_version,
                status=arguments.status,
                note=safe_note,
            )
            if slots_for_turn is not None:
                slots_for_turn.pop(slot, None)
            if arguments.status in ("done", "failed") and on_slot_closed is not None:
                on_slot_closed(guidance_id)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "updated": True,
                        "status": updated.status,
                        "reason": updated.status,
                        "slot": slot,
                    },
                )
            )
        except (ResourceNotFoundError, BusinessConflictError, BusinessPolicyError) as exc:
            if slots_for_turn is not None:
                slots_for_turn.pop(slot, None)
            if on_slot_closed is not None:
                on_slot_closed(guidance_id)
            reason = (
                "expired_or_unavailable"
                if getattr(exc, "code", None) == "guidance_expired"
                else "already_closed_or_changed"
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "updated": False,
                        "reason": reason,
                        "slot": slot,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return RegisteredTool(
        name="update_guidance_note",
        description=tool_description_from_model(UpdateGuidanceNoteArguments),
        arguments_model=UpdateGuidanceNoteArguments,
        handler=keep_workspace,
        executor=exec_update_guidance,
        return_types=("ordinary",),
        progress=DEFAULT_TOOL_PROGRESS,
        retry_guidance=_UPDATE_GUIDANCE_RETRY_GUIDANCE,
        hooks=(FeedbackOnlyHook(_render_update_guidance_feedback),),
    )
