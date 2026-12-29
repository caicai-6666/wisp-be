"""组三 · 个人台账精确回忆之脚（1 个业务工具）：recall_my_context（支持受限视图程序级硬覆写）。"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.progress import ToolProgress
from pydantic import BaseModel, ConfigDict, Field

from app.service.artifact import ArtifactService
from app.service.errors import ResourceNotFoundError
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService

from app.tool.common import (
    compact_tool_json_schema,
    error_execution,
    fence_untrusted_text,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)


class RecallMyContextArguments(BaseModel):
    """当你需要检索本人笔记目录及可选原件元数据与协同清单时，使用这个工具。笔记仅返轻索引，正文调 read_work_note；随后可调 edit_work_note、manage_work_note、inspect_artifact、resolve_relay 或 finish_task。仅查本人。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    query: str | None = Field(
        default=None,
        max_length=200,
        description="笔记关键词；省略不滤。",
    )
    tags: list[Annotated[str, Field(description="标签。")]] = Field(
        default_factory=list,
        max_length=20,
        description="笔记标签全匹配(≤20)；省略不滤。",
    )
    visibility: Literal["private", "shareable", "all"] = Field(
        default="all",
        description="笔记可见性：private/shareable/all(默认)。",
    )
    include_artifacts: bool = Field(
        default=True,
        description="附本人原件元数据，默认 true。",
    )
    include_relays: bool = Field(
        default=True,
        description="附近期未关闭协同，默认 true。",
    )
    since_utc: datetime | None = Field(
        default=None,
        description="笔记更新时间起始 UTC；省略不限。",
    )
    until_utc: datetime | None = Field(
        default=None,
        description="笔记更新时间结束 UTC；省略不限。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="每类上限 1~100(默认 20)。",
    )


class RestrictedRecallMyContextArguments(RecallMyContextArguments):
    """当你需要核实本人是否有已授权可共享（shareable）工作笔记目录或公开原件支撑直接答复当前来信时，使用这个工具。笔记仅返轻索引，核验正文须调 read_shareable_work_note；证据充分且客观时调 resolve_relay(action="reply_direct")，存在缺口或需拍板时调 resolve_relay(action="request_owner_review")。不会读取私密笔记、隐藏原件、原件正文或其他协同，无命中勿编造。"""

    visibility: Literal["private", "shareable", "all"] = Field(
        default="all",
        description="当前场景强制仅核查本人未撤回 shareable 笔记（无论传入何值均限定可共享笔记）。",
    )
    include_artifacts: bool = Field(
        default=True,
        description="附本人未删除公开（shareable）原件元数据（绝不返回 private 原件或正文），默认 true。",
    )
    include_relays: bool = Field(
        default=True,
        description="当前场景仅核查可共享证据，无论传入何值均不返回其他协同记录。",
    )


class ReadShareableWorkNoteArguments(BaseModel):
    """当你需要按行号核验本人已授权可共享（shareable）工作笔记正文时，使用这个工具。返元信息与带行号正文；读毕调 resolve_relay。仅可读本人未撤回 shareable 笔记，禁读 private，失败勿臆测。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    note_id: str = Field(
        min_length=36,
        max_length=36,
        description="本人 shareable 笔记 UUID（取自 recall_my_context）。",
    )
    start_line: int = Field(
        default=1,
        ge=1,
        description="起始行(1 起，默认 1)。",
    )
    end_line: int | None = Field(
        default=None,
        ge=1,
        description="结束行；省略按默认窗口截断。",
    )


def _render_recall_feedback(
    _arguments: RecallMyContextArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("回忆个人台账", execution)
    payload = execution.result.tool_result
    notes = payload.get("notes") or []
    artifacts = payload.get("artifacts") or []
    relays = payload.get("relays") or []
    restricted = bool(payload.get("restricted_shareable_only"))
    header = "### 个人共享台账回忆结果（受限评估视图）" if restricted else "### 个人台账回忆结果"
    lines = [header]

    if not notes and not artifacts and not relays:
        lines.append("- 查询已完成，当前条件下无匹配记录。")
        return with_feedback(execution, "\n".join(lines))

    lines.append(f"\n#### 工作笔记轻索引（{len(notes)} 条）")
    if notes:
        for idx, n in enumerate(notes, 1):
            if not isinstance(n, dict):
                continue
            lines.append(
                f"{idx}. [{n.get('visibility')}] `{n.get('relative_path')}` (`{n.get('note_id')}`) "
                f"· {n.get('category')} · v{n.get('version')} · {n.get('line_count')} 行 · UTC {n.get('updated_at')}\n"
                f"   - 标题：{sanitize_inline(str(n.get('title') or ''), max_len=100)} "
                f"| 摘要：{sanitize_inline(str(n.get('description') or ''), max_len=200)}"
            )
        if restricted:
            lines.append("- 提示：此处仅返轻索引；需核验正文请按 `note_id` 调 `read_shareable_work_note`。")
        else:
            lines.append("- 提示：此处仅返轻索引；需读正文请按 `note_id` 或 `relative_path` 调 `read_work_note`。")
    else:
        lines.append("- 无匹配工作笔记。")

    lines.append("\n#### 公开原件元数据（{0} 条）".format(len(artifacts)) if restricted else f"\n#### 附件元数据（{len(artifacts)} 条）")
    if artifacts:
        for idx, a in enumerate(artifacts, 1):
            if not isinstance(a, dict):
                continue
            sealed = "（隐藏仅本人可见，不可外泄）" if a.get("visibility") == "private" else "（公开可引荐）"
            lines.append(
                f"{idx}. `{a.get('artifact_id')}` {sanitize_inline(str(a.get('filename') or ''))} "
                f"| 可见性：{a.get('visibility')}{sealed}"
            )
    else:
        lines.append("- 无匹配或未请求公开原件元数据。" if restricted else "- 无匹配或未请求附件元数据。")

    if not restricted:
        lines.append(f"\n#### 近期协同（{len(relays)} 条）")
        if relays:
            for idx, r in enumerate(relays, 1):
                if not isinstance(r, dict):
                    continue
                lines.append(
                    f"{idx}. [{r.get('status')}] 对方：{sanitize_inline(str(r.get('counterpart_name') or ''))} "
                    f"| 编号：`{r.get('relay_id')}` | 摘要：{sanitize_inline(str(r.get('summary') or ''), max_len=140)}"
                )
        else:
            lines.append("- 无匹配或未请求近期协同。")

    return with_feedback(execution, "\n".join(lines))


def _render_read_shareable_note_feedback(
    _arguments: ReadShareableWorkNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查阅共享工作笔记", execution)
    payload = execution.result.tool_result
    total_lines = int(payload.get("total_lines") or 0)
    start_line = int(payload.get("start_line") or 1)
    end_line = int(payload.get("end_line") or 0)
    has_more = bool(payload.get("has_more"))
    more_hint = (
        f"（后文尚有内容，可传 start_line={end_line + 1} 续读）"
        if has_more
        else "（已读至末行）"
    )
    body = str(payload.get("content") or "") if total_lines > 0 else "(空文件)"
    text = (
        f"### 共享工作笔记正文（受限评估视图）\n"
        f"- 路径：`{sanitize_inline(str(payload.get('relative_path') or ''))}` | 编号：`{payload.get('note_id')}` | v{payload.get('version')}\n"
        f"- 标题：{sanitize_inline(str(payload.get('title') or ''), max_len=120)}\n"
        f"- 摘要：{sanitize_inline(str(payload.get('description') or ''), max_len=240)}\n"
        f"- 行范围：{start_line}-{end_line} / 共 {total_lines} 行 {more_hint}\n"
        f"- 可见性：公开（shareable，允许用于核验客观事实答复）\n\n"
        f"{fence_untrusted_text(body)}"
    )
    return with_feedback(execution, text)


def build_recall_my_context_tool(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
    relay_service: RelayService,
    restricted_shareable_only: bool = False,
) -> RegisteredTool:
    """构建 recall_my_context；受限协同评估视图中程序级硬覆写仅查 shareable 笔记轻索引与 shareable 原件元数据（零读盘、禁无关传话）。"""

    async def exec_recall(arguments: RecallMyContextArguments) -> ToolExecution:
        try:
            if restricted_shareable_only:
                effective_visibility: Literal["private", "shareable"] | None = "shareable"
                effective_artifacts = arguments.include_artifacts
                effective_artifact_visibility: Literal["shareable"] | None = "shareable"
                effective_relays = False
            else:
                effective_visibility = None if arguments.visibility == "all" else arguments.visibility
                effective_artifacts = arguments.include_artifacts
                effective_artifact_visibility = None
                effective_relays = arguments.include_relays

            notes = await work_note_service.list_notes(
                owner_employee_id,
                visibility=effective_visibility,
                query=arguments.query,
                tags=arguments.tags,
                since_utc=arguments.since_utc,
                until_utc=arguments.until_utc,
                limit=arguments.limit,
            )
            artifacts = (
                await artifact_service.list_artifacts(
                    owner_employee_id,
                    include_withdrawn=False,
                    visibility=effective_artifact_visibility,
                    limit=arguments.limit,
                )
                if effective_artifacts
                else []
            )
            relays = (
                await relay_service.list_relays(
                    owner_employee_id,
                    status_filter=None,
                    direction="all",
                    limit=arguments.limit,
                )
                if effective_relays
                else []
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "restricted_shareable_only": restricted_shareable_only,
                        "notes": [
                            {
                                "relative_path": n.relative_path,
                                "note_id": n.note_id,
                                "title": n.title,
                                "description": n.description,
                                "visibility": n.visibility,
                                "category": n.category,
                                "line_count": n.line_count,
                                "version": n.version,
                                "updated_at": n.updated_at.isoformat(),
                            }
                            for n in notes
                        ],
                        "artifacts": [
                            {
                                "artifact_id": a.artifact_id,
                                "filename": a.filename,
                                "mime_type": a.mime_type,
                                "sensitivity_level": a.sensitivity_level,
                                "visibility": a.visibility,
                                "updated_at": a.updated_at.isoformat(),
                            }
                            for a in artifacts
                        ],
                        "relays": [
                            {
                                "relay_id": item.relay.relay_id,
                                "counterpart_name": item.counterpart_name,
                                "intent": item.relay.intent,
                                "status": item.relay.status,
                                "summary": item.relay.summary,
                                "updated_at": item.relay.updated_at.isoformat(),
                            }
                            for item in relays
                        ],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    args_model = (
        RestrictedRecallMyContextArguments
        if restricted_shareable_only
        else RecallMyContextArguments
    )
    return RegisteredTool(
        name="recall_my_context",
        description=tool_description_from_model(args_model),
        arguments_model=args_model,
        handler=keep_workspace,
        executor=exec_recall,
        return_types=("ordinary",),
        progress=ToolProgress(type="local-search", message="正在检索个人工作记录"),
        hooks=(FeedbackOnlyHook(_render_recall_feedback),),
    )


def build_read_shareable_work_note_tool(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
) -> RegisteredTool:
    """构建受限评估专用 read_shareable_work_note（程序级硬锁仅可读当前主人未撤回 shareable 笔记）。"""

    async def exec_read_shareable_note(arguments: ReadShareableWorkNoteArguments) -> ToolExecution:
        try:
            note_slice = await work_note_service.read_note(
                owner_employee_id,
                note_id=arguments.note_id,
                start_line=arguments.start_line,
                end_line=arguments.end_line,
                shareable_only=True,
                owner_only=True,
            )
            note = note_slice.note
            if note.employee_id != owner_employee_id or note.visibility != "shareable":
                raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
            numbered = "\n".join(f"{ln}: {text}" for ln, text in note_slice.lines)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "note_id": note.note_id,
                        "relative_path": note.relative_path,
                        "title": note.title,
                        "description": note.description,
                        "visibility": note.visibility,
                        "version": note.version,
                        "total_lines": note_slice.total_lines,
                        "start_line": note_slice.start_line,
                        "end_line": note_slice.end_line,
                        "has_more": note_slice.has_more,
                        "content": numbered,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return RegisteredTool(
        name="read_shareable_work_note",
        description=tool_description_from_model(ReadShareableWorkNoteArguments),
        arguments_model=ReadShareableWorkNoteArguments,
        handler=keep_workspace,
        executor=exec_read_shareable_note,
        return_types=("ordinary",),
        progress=ToolProgress(type="local-search", message="正在查阅共享工作笔记"),
        hooks=(FeedbackOnlyHook(_render_read_shareable_note_feedback),),
    )
