"""预留冻结分身专属窄写入工具：leave_guidance_note（仅写 wisp_guidance_notes，严禁挂入前台 Wisp）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from pydantic import BaseModel, ConfigDict, Field

from app.service.guidance_note import GuidanceNoteService

from .common import error_execution, keep_workspace, render_error_feedback, sanitize_inline, with_feedback


class LeaveGuidanceNoteArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str = Field(
        min_length=1,
        max_length=128,
        description="需要前台下次与主人对话时顺口留意的简短主题标题。",
    )
    guidance_text: str = Field(
        min_length=1,
        max_length=1000,
        description="给前台个人 Wisp 的具体温和提示内容（不写内部 ID 或工程指令）。",
    )
    source_summary: str | None = Field(
        default=None,
        max_length=500,
        description="可选简短来源说明，仅供留档参考。",
    )
    ttl_hours: int | None = Field(
        default=168,
        ge=1,
        le=720,
        description="小纸条有效小时数（1..720，默认 168 小时即 7 天）；留空表示不过期。",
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


def build_leave_guidance_note_tool(
    *,
    owner_employee_id: str,
    guidance_service: GuidanceNoteService,
) -> RegisteredTool:
    """构建供未来后台/冻结分身使用的窄写入工具（不暴露 owner_employee_id）。"""

    async def exec_leave_guidance(arguments: LeaveGuidanceNoteArguments) -> ToolExecution:
        try:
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
                expires_at=expires_at,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "guidance_id": record.guidance_id,
                        "topic": record.topic,
                        "status": record.status,
                        "expires_at": record.expires_at.isoformat() if record.expires_at else None,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return RegisteredTool(
        name="leave_guidance_note",
        description="向目标员工的小纸条提示队列写入一条温和的待跟进提示，受有效条数上限与过期时间控制。",
        arguments_model=LeaveGuidanceNoteArguments,
        handler=keep_workspace,
        executor=exec_leave_guidance,
        return_types=("ordinary",),
        hooks=(FeedbackOnlyHook(_render_leave_guidance_feedback),),
    )
