"""组一 · 快速记录与原件查看之手（3 个业务工具）：append_work_note、mark_correction_or_withdraw、inspect_artifact。"""

from __future__ import annotations

from typing import Annotated, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from pydantic import BaseModel, ConfigDict, Field

from app.service.artifact import ArtifactService
from app.service.work_note import WorkNoteService

from .common import (
    current_source_task_id,
    error_execution,
    fence_untrusted_text,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    with_feedback,
)

NoteCategory = Literal["fact", "process", "knowhow", "decision", "todo", "other"]
NoteVisibility = Literal["private", "shareable"]


class AppendWorkNoteArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(
        min_length=1,
        max_length=4000,
        description="需要落账的自包含工作要点正文，写明具体对象、事实、步骤或结论。",
    )
    category: NoteCategory = Field(
        default="fact",
        description="要点类别：fact（事实）、process（流程）、knowhow（诀窍）、decision（决定）、todo（待办）或 other（其他）。",
    )
    tags: list[Annotated[str, Field(description="单条简短关键词标签文本。")]] = Field(
        default_factory=list,
        max_length=20,
        description="可选简短标签列表，便于后续按标签精确回忆；无标签时传空列表。",
    )
    visibility: NoteVisibility = Field(
        default="private",
        description="可见性：private（仅主人私密，默认）或 shareable（允许在方案 A 下引用直答同事）。",
    )
    idempotency_key: str | None = Field(
        default=None,
        max_length=128,
        description="可选防重幂等键；缺省由宿主按本轮消息与内容摘要自动生成。",
    )


class MarkCorrectionOrWithdrawArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_note_id: str = Field(
        min_length=36,
        max_length=36,
        description="需要纠偏或撤回的本人工作笔记 UUID（来自先前记录或 recall_my_context）。",
    )
    action: Literal["correct", "withdraw"] = Field(
        description="动作类型：correct（新增纠偏笔记并关联原记录）或 withdraw（逻辑撤回原记录）。",
    )
    corrected_content: str | None = Field(
        default=None,
        max_length=4000,
        description="仅 action='correct' 时必填，用于替换原结论的新工作要点正文。",
    )
    reason: str | None = Field(
        default=None,
        max_length=500,
        description="可选简短纠偏或撤回原因，仅供语义说明。",
    )
    visibility: NoteVisibility | None = Field(
        default=None,
        description="纠偏新笔记的可选可见性：private 或 shareable；缺省沿用原笔记可见性。",
    )


class InspectArtifactArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    artifact_id: str = Field(
        min_length=36,
        max_length=36,
        description="待查阅的本人原件 UUID（来自附件清单）。",
    )
    chunk_index: int = Field(
        default=1,
        ge=1,
        description="从 1 开始的分段序号，用于逐段读取较长文本原件。",
    )
    max_chars: int = Field(
        default=2000,
        ge=200,
        le=4000,
        description="单次返回的最大字符数，受服务端上限约束。",
    )


def _render_append_feedback(
    _arguments: AppendWorkNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("记录工作笔记", execution)
    payload = execution.result.tool_result
    if payload.get("deduplicated"):
        return with_feedback(
            execution,
            f"### 工作笔记已存在（未重复写入）\n"
            f"- 笔记编号：`{payload.get('note_id')}`\n"
            f"- 类别：{payload.get('category')} | 可见性：{payload.get('visibility')}\n"
            f"- 说明：相同要点已记录在台账中，无需再次写入。",
        )
    return with_feedback(
        execution,
        f"### 已记录工作笔记\n"
        f"- 笔记编号：`{payload.get('note_id')}`\n"
        f"- 类别：{payload.get('category')} | 可见性：{payload.get('visibility')} | 版本：{payload.get('version')}\n"
        f"- 写入时间（UTC）：{payload.get('created_at')}",
    )


def _render_correction_feedback(
    _arguments: MarkCorrectionOrWithdrawArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("纠偏或撤回工作笔记", execution)
    payload = execution.result.tool_result
    if payload.get("action") == "withdraw":
        if payload.get("no_change"):
            return with_feedback(
                execution,
                f"### 笔记已处于撤回状态（无需重复操作）\n"
                f"- 目标笔记：`{payload.get('target_note_id')}`\n"
                f"- 撤回时间（UTC）：{payload.get('withdrawn_at')}",
            )
        return with_feedback(
            execution,
            f"### 已撤回工作笔记\n"
            f"- 目标笔记：`{payload.get('target_note_id')}`\n"
            f"- 撤回时间（UTC）：{payload.get('withdrawn_at')}\n"
            f"- 说明：该记录已逻辑撤回，不再参与后续召回与共享直答（历史留痕已保留）。",
        )
    return with_feedback(
        execution,
        f"### 已纠偏工作笔记\n"
        f"- 原记录（已逻辑撤回）：`{payload.get('target_note_id')}`\n"
        f"- 新记录：`{payload.get('new_note_id')}`（可见性：{payload.get('visibility')}）\n"
        f"- 说明：后续召回将使用新记录，原记录已保留在历史链中。",
    )


def _render_inspect_feedback(
    _arguments: InspectArtifactArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查看原件内容", execution)
    payload = execution.result.tool_result
    approval = str(payload.get("approval_status") or "")
    warning = (
        "隔离暂存待审（严禁在跨同事协同中引用或外泄此原件内容）"
        if approval == "pending"
        else f"审批状态：{approval}"
    )
    excerpt = str(payload.get("content_excerpt") or "")
    truncated_hint = "（后文尚有内容，可增大 chunk_index 继续查看）" if payload.get("truncated") else "（已读至末段）"
    text = (
        f"### 原件分段内容\n"
        f"- 文件名：{sanitize_inline(str(payload.get('filename') or ''))}\n"
        f"- 原件编号：`{payload.get('artifact_id')}` | 类型：{payload.get('mime_type')}\n"
        f"- 分段：第 {payload.get('chunk_index')} / {payload.get('total_chunks')} 段 {truncated_hint}\n"
        f"- 安全提示：{warning}\n\n"
        f"{fence_untrusted_text(excerpt)}"
    )
    return with_feedback(execution, text)


def build_group1_tools(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
) -> tuple[RegisteredTool, ...]:
    """构建组一 3 个工具，归属主体 owner_employee_id 由服务端闭包强绑定。"""

    async def exec_append_work_note(arguments: AppendWorkNoteArguments) -> ToolExecution:
        try:
            res = await work_note_service.append_note(
                owner_employee_id,
                content=arguments.content,
                category=arguments.category,
                tags=arguments.tags,
                visibility=arguments.visibility,
                idempotency_key=arguments.idempotency_key,
                source_task_id=current_source_task_id(),
            )
            note = res.note
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "note_id": note.note_id,
                        "category": note.category,
                        "visibility": note.visibility,
                        "version": note.version,
                        "created_at": note.created_at.isoformat(),
                        "deduplicated": res.deduplicated,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_mark_correction_or_withdraw(
        arguments: MarkCorrectionOrWithdrawArguments,
    ) -> ToolExecution:
        try:
            if arguments.action == "withdraw":
                res = await work_note_service.withdraw_note(
                    owner_employee_id,
                    note_id=arguments.target_note_id,
                    expected_version=None,
                )
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "target_note_id": res.record_id,
                            "action": "withdraw",
                            "withdrawn_at": res.withdrawn_at.isoformat(),
                            "version": res.version,
                            "no_change": res.no_change,
                        },
                    )
                )
            if not arguments.corrected_content or not arguments.corrected_content.strip():
                raise ValueError("action='correct' 时必须提供非空 corrected_content。")
            res_corr = await work_note_service.correct_note(
                owner_employee_id,
                target_note_id=arguments.target_note_id,
                expected_version=None,
                corrected_content=arguments.corrected_content,
                visibility=arguments.visibility,
                source_task_id=current_source_task_id(),
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "target_note_id": res_corr.previous_note.note_id,
                        "action": "correct",
                        "new_note_id": res_corr.new_note.note_id,
                        "visibility": res_corr.new_note.visibility,
                        "version": res_corr.new_note.version,
                        "no_change": False,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_inspect_artifact(arguments: InspectArtifactArguments) -> ToolExecution:
        try:
            chunk = await artifact_service.inspect_artifact(
                owner_employee_id,
                artifact_id=arguments.artifact_id,
                chunk_index=arguments.chunk_index,
                max_chars=arguments.max_chars,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "artifact_id": chunk.artifact_id,
                        "filename": chunk.filename,
                        "mime_type": chunk.mime_type,
                        "approval_status": chunk.approval_status,
                        "sensitivity_level": chunk.sensitivity_level,
                        "chunk_index": chunk.chunk_index,
                        "total_chunks": chunk.total_chunks,
                        "content_excerpt": chunk.content_excerpt,
                        "truncated": chunk.truncated,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return (
        RegisteredTool(
            name="append_work_note",
            description="将主人陈述的真实工作事实、操作步骤、诀窍、流程或决定写入个人工作笔记台账（默认 private）。",
            arguments_model=AppendWorkNoteArguments,
            handler=keep_workspace,
            executor=exec_append_work_note,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_append_feedback),),
        ),
        RegisteredTool(
            name="mark_correction_or_withdraw",
            description="对主人已有工作笔记执行纠偏（新建关联记录并撤回旧记录）或逻辑撤回，不物理删除历史。",
            arguments_model=MarkCorrectionOrWithdrawArguments,
            handler=keep_workspace,
            executor=exec_mark_correction_or_withdraw,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_correction_feedback),),
        ),
        RegisteredTool(
            name="inspect_artifact",
            description="按需分段读取宿主已登记的本人原件内容；隔离待审（pending）原件严禁外泄至跨同事协同。",
            arguments_model=InspectArtifactArguments,
            handler=keep_workspace,
            executor=exec_inspect_artifact,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_inspect_feedback),),
        ),
    )
