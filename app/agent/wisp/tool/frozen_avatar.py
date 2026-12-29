"""冻结分身专属只读/窄写入工具（默认 7 项自定义 + hy-memory readonly；只读矿工 6 项自定义）与后台直写小纸条工具工厂。"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from pydantic import BaseModel, ConfigDict, Field

from app.model import VALID_RELAY_STATUSES, ensure_utc_datetime, ensure_uuid_v4
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.guidance_note import GuidanceNoteService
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

from .guidance import build_leave_guidance_note_tool


def _parse_optional_iso(raw: str | None) -> datetime | None:
    if raw is None or not raw.strip():
        return None
    parsed = datetime.fromisoformat(raw.strip())
    return ensure_utc_datetime(parsed)


class ReadOwnerWorkNotesArguments(BaseModel):
    """当你需要只读浏览当前员工的工作笔记轻索引目录（含私密、可共享及纠偏链）时，使用这个工具。返路径、编号、摘要与版本（不含正文）；需读正文再调 inspect_owner_work_note，或调 finish_task。严格只读且不越冻结边界。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    query: str | None = Field(default=None, max_length=200, description="可选关键词；省略或 null 不过滤。")
    category: str | None = Field(default=None, max_length=64, description="可选类别：fact 事实/process 流程/knowhow 诀窍/decision 决定/todo 待办/other 其他；省略或 null 不限。")
    since_iso: str | None = Field(default=None, max_length=64, description="可选起始时间（UTC ISO-8601，如\"2026-12-20T00:00:00Z\"）；省略或 null 不限。")
    until_iso: str | None = Field(default=None, max_length=64, description="可选结束时间（UTC ISO-8601）；省略或 null 时不额外截断（若会话设有冻结边界则自动截断至该边界）。")
    include_withdrawn: bool = Field(default=False, description="是否含已撤回/被纠偏记录，默认 false。")
    limit: int = Field(default=30, ge=1, le=100, description="最大条数（1~100，默认 30）。")


class InspectOwnerWorkNoteArguments(BaseModel):
    """当你需要按行号只读查阅当前员工单份未撤回工作笔记正文时，使用这个工具。返回元信息与带行号正文；仍有后续可递增 start_line 续读，读足调 finish_task。严格受冻结边界约束，无权限或超边界勿臆测。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    note_id: str = Field(min_length=36, max_length=36, description="笔记 36 位 UUID，取自 read_owner_work_notes。")
    start_line: int = Field(default=1, ge=1, description="起始行(1 起，默认 1)。")
    end_line: int | None = Field(default=None, ge=1, description="结束行；省略按默认窗口截断。")


class ReadOwnerRelaysArguments(BaseModel):
    """当你需要只读查阅当前员工收发的交互记录（含 closed 全部 5 态）时，使用这个工具。返回方向、对方、意图、状态、摘要与回复；随后可继续调 read_owner_work_notes、list_owner_artifacts 核对，或调 finish_task 作答。严格只读，不越过冻结边界。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    direction: Literal["all", "inbound", "outbound"] = Field(
        default="all",
        description="方向：all 全部（默认）、inbound 收到、outbound 发出。",
    )
    status: str | None = Field(
        default=None,
        max_length=32,
        description="可选状态：pending_owner_review 待主人确认/waiting_reply 待回复/answered_direct 已直答/answered_confirmed 已确认/closed 已关闭；省略或 null 返回全部。",
    )
    query: str | None = Field(default=None, max_length=200, description="可选摘要关键词；省略或 null 不过滤。")
    since_iso: str | None = Field(default=None, max_length=64, description="可选起始时间（UTC ISO-8601，如\"2026-12-20T00:00:00Z\"）；省略或 null 不限。")
    until_iso: str | None = Field(default=None, max_length=64, description="可选结束时间（UTC ISO-8601）；省略或 null 时不额外截断（若会话设有冻结边界则自动截断至该边界）。")
    limit: int = Field(default=30, ge=1, le=100, description="最大条数（1~100，默认 30）。")


class ListOwnerArtifactsArguments(BaseModel):
    """当你需要只读列出当前员工未删除的原件元数据、敏感级与可见性时，使用这个工具。返回编号、文件名、大小、敏感级与可见性（不含正文）；需看正文时传 artifact_id 给 inspect_owner_artifact，否则调 finish_task 作答。不越过冻结边界。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    include_withdrawn: bool = Field(default=False, description="预留兼容字段（已删除原件已物理清除，列表始终仅返回未删除原件）；省略或 false 即可。")
    limit: int = Field(default=20, ge=1, le=100, description="最大件数（1~100，默认 20）。")


class InspectOwnerArtifactArguments(BaseModel):
    """当你需要按字符偏移只读分段查看当前员工原件内容时，使用这个工具。返回文件名、敏感级、可见性、偏移、总字数与片段；仍有后续时按上次反馈“下次请传 offset=...”中的数值续读，读足后调 finish_task 作答。隐藏或敏感正文被拒时勿猜测。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    artifact_id: str = Field(min_length=36, max_length=36, description="原件 36 位 UUID，取自 list_owner_artifacts。")
    offset: int = Field(default=0, ge=0, description="字符偏移量，首次传 0；仍有后续时按上次反馈“下次请传 offset=...”中的数值续读。")
    max_chars: int = Field(default=2000, ge=100, le=8000, description="单次最大字符数（100~8000，默认 2000）。")


class ListActiveGuidanceNotesArguments(BaseModel):
    """当你需要只读查看当前员工有效小纸条队列与剩余容量时，使用这个工具。返回有效总数、上限、展示数及主题内容；仅当当前会话具备写权限且可用工具包含 leave_guidance_note、确有余量且无重复时才可调用，纯只读场景直接据实反馈并调 finish_task。严格只读，勿暴露内部编号。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    limit: int = Field(default=20, ge=1, le=50, description="最大展示条数（1~50，默认 20）。")


class ListEmployeeGuidanceNotesArguments(BaseModel):
    """当你需要只读查看指定员工有效小纸条队列与剩余容量时，使用这个工具。返回有效总数、上限、展示数、主题内容与可选事件 ID；无重复且有余量时调 leave_employee_guidance_note，否则继续核查或调 finish_task。须传入真实 employee_id。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(min_length=1, max_length=64, description="目标员工 ID，取自参与人列表或花名册。")
    limit: int = Field(default=20, ge=1, le=50, description="最大展示条数（1~50，默认 20）。")


class LeaveEmployeeGuidanceNoteArguments(BaseModel):
    """当你需要直接向指定员工写入温和跟进小纸条时，使用这个工具。队列未超限时返回员工 ID、主题与写入状态（同防重键幂等）；写入前先调 list_employee_guidance_notes 核对队列，成功后继续处理或调 finish_task。禁含敏感原文，失败勿声称成功。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(min_length=1, max_length=64, description="系统内真实目标员工 ID。")
    topic: str = Field(min_length=1, max_length=128, description="简短主题，如\"补充审批时间确认\"；禁含敏感原文。")
    guidance_text: str = Field(min_length=1, max_length=1000, description="以贴身助手自发帮主人记清、防遗漏的温和备忘视角撰写；禁查岗/后台核实/他人反映等上帝视角、敏感原文或工程指令。")
    source_summary: str | None = Field(default=None, max_length=500, description="可选脱敏来源说明；省略或 null 表示无。")
    source_event_id: str | None = Field(default=None, max_length=64, description="可选关联事件 UUID v4；省略或 null 不关联。")
    idempotency_key: str | None = Field(default=None, max_length=128, description="可选防重键（1~128 字符）；省略或 null 不做自定义去重。")
    ttl_hours: int | None = Field(default=168, ge=1, le=720, description="有效小时数（1~720，默认 168）；传 null 表示不过期。")


def _render_owner_work_notes(
    _args: ReadOwnerWorkNotesArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("读取个人工作笔记", execution)
    notes = execution.result.tool_result.get("notes") or []
    if not notes:
        return with_feedback(execution, "未查到符合条件的个人工作笔记。")
    lines = [f"### 个人工作笔记轻目录（共 {len(notes)} 条，含 private 与 shareable）"]
    for item in notes:
        sup = f" | 替代: {item['supersedes_note_id']}" if item.get("supersedes_note_id") else ""
        wd = " | 已撤回" if item.get("withdrawn_at") else ""
        lines.append(
            f"- [{item['visibility']}] `{item.get('relative_path')}` ({item['category']}) "
            f"{item['note_id']} | v{item.get('version')} | {item.get('line_count')} 行{sup}{wd}\n"
            f"  标题：{sanitize_inline(str(item.get('title') or ''), max_len=100)} "
            f"| 摘要：{sanitize_inline(str(item.get('description') or ''), max_len=200)}"
        )
    lines.append("（此处仅返轻目录；需看正文请传 note_id 调 inspect_owner_work_note。）")
    return with_feedback(execution, "\n".join(lines))


def _render_inspect_work_note(
    _args: InspectOwnerWorkNoteArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查阅个人工作笔记", execution)
    data = execution.result.tool_result
    total_lines = int(data.get("total_lines") or 0)
    start_line = int(data.get("start_line") or 1)
    end_line = int(data.get("end_line") or 0)
    more_hint = (
        f"仍有后续行，可传 start_line={end_line + 1} 续读"
        if data.get("has_more")
        else "已读至末行"
    )
    body = str(data.get("content") or "") if total_lines > 0 else "(空文件)"
    return with_feedback(
        execution,
        f"### 个人工作笔记正文：`{sanitize_inline(str(data.get('relative_path') or ''))}`\n"
        f"- ID：{data.get('note_id')} | 可见性：{data.get('visibility')} | 类别：{data.get('category')} | v{data.get('version')}\n"
        f"- 标题：{sanitize_inline(str(data.get('title') or ''), max_len=120)}\n"
        f"- 摘要：{sanitize_inline(str(data.get('description') or ''), max_len=240)}\n"
        f"- 行范围：{start_line}-{end_line} / 共 {total_lines} 行（{more_hint}）\n\n"
        f"{fence_untrusted_text(body)}",
    )


def _render_owner_relays(
    _args: ReadOwnerRelaysArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("读取交互记录", execution)
    relays = execution.result.tool_result.get("relays") or []
    if not relays:
        return with_feedback(execution, "未查到符合条件的交互记录。")
    lines = [f"### 本人交互记录（共 {len(relays)} 条，含 closed）"]
    for item in relays:
        reply = f" | 答复：{sanitize_inline(str(item['reply_summary']))}" if item.get("reply_summary") else ""
        lines.append(
            f"- [{item['status']}] {item['direction']} {item['intent']} | 对象：{sanitize_inline(str(item['counterpart_name']))} "
            f"| 摘要：{sanitize_inline(str(item['summary']))}{reply}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_list_artifacts(
    _args: ListOwnerArtifactsArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("列出原件元数据", execution)
    artifacts = execution.result.tool_result.get("artifacts") or []
    if not artifacts:
        return with_feedback(execution, "当前员工暂无符合条件的原件记录。")
    lines = [f"### 原件元数据清单（共 {len(artifacts)} 件）"]
    for art in artifacts:
        wd = " | 已删除" if art.get("withdrawn_at") else ""
        lines.append(
            f"- {art['artifact_id']} | {sanitize_inline(str(art['filename']))} "
            f"| {art['mime_type']} | {art['size_bytes']} 字节 | 敏感级：{art['sensitivity_level']} "
            f"| 可见性：{art['visibility']}{wd}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_inspect_artifact(
    _args: InspectOwnerArtifactArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("分段读取原件", execution)
    data = execution.result.tool_result
    more_hint = (
        f"仍有后续内容，下次请传 offset={data.get('next_offset')}"
        if data.get("has_more")
        else "已读至末尾。"
    )
    return with_feedback(
        execution,
        f"### 原件只读片段：{sanitize_inline(str(data.get('filename') or ''))}\n"
        f"- ID：{data.get('artifact_id')} | 敏感级：{data.get('sensitivity_level')} | 可见性：{data.get('visibility')}\n"
        f"- 偏移：{data.get('offset')} / 总字符：{data.get('total_chars')}（{more_hint}）\n"
        f"---\n{data.get('content_chunk') or ''}",
    )


def _render_guidance_list(
    execution: ToolExecution,
    heading: str,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback(heading, execution)
    data = execution.result.tool_result
    notes = data.get("notes") or []
    count = data.get("active_count", len(notes))
    returned = data.get("returned_count", len(notes))
    max_active = data.get("max_active")
    header = f"### {heading}（有效 {count} / 上限 {max_active}，本次展示 {returned} 条）"
    if not notes:
        return with_feedback(execution, f"{header}\n当前无有效小纸条，可按需留条。")
    lines = [header]
    for item in notes:
        evt_hint = f" | 关联事件：{item['source_event_id']}" if item.get("source_event_id") else ""
        lines.append(
            f"- 主题：{sanitize_inline(str(item['topic']))}{evt_hint}\n"
            f"  内容：{sanitize_inline(str(item['guidance_text']))}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_active_guidance_feedback(
    _args: ListActiveGuidanceNotesArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    return _render_guidance_list(execution, "当前有效小纸条队列")


def _render_employee_guidance_list_feedback(
    _args: ListEmployeeGuidanceNotesArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    return _render_guidance_list(execution, "目标员工有效小纸条队列")


def _render_leave_employee_guidance_feedback(
    _args: LeaveEmployeeGuidanceNoteArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("后台直写小纸条", execution)
    payload = execution.result.tool_result
    return with_feedback(
        execution,
        f"### 已写入小纸条\n"
        f"- 员工：{sanitize_inline(str(payload.get('employee_id') or ''))}\n"
        f"- 主题：{sanitize_inline(str(payload.get('topic') or ''))}\n"
        f"- 状态：{payload.get('status')}",
    )


def build_frozen_avatar_custom_tools(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    relay_repo: RelayRepository,
    employee_repo: EmployeeRepository,
    artifact_service: ArtifactService,
    guidance_service: GuidanceNoteService,
    guidance_max_active: int,
    default_source_event_id: str | None = None,
    cutoff_at: datetime | None = None,
    allow_write_guidance: bool = True,
    allow_inspect_sensitive_artifacts: bool = True,
    on_sensitive_chunk_read: Callable[[str, str, int, str], None] | None = None,
) -> tuple[RegisteredTool, ...]:
    """构建冻结分身自定义工具（默认 7 项；只读矿工分身关闭留条后 6 项，严守 cutoff_at 与敏感正文限制）。"""
    safe_cutoff = ensure_utc_datetime(cutoff_at) if cutoff_at is not None else None

    def _clamp_until(raw_until: datetime | None) -> datetime | None:
        if safe_cutoff is None:
            return raw_until
        if raw_until is None:
            return safe_cutoff
        return min(raw_until, safe_cutoff)

    async def exec_read_work_notes(arguments: ReadOwnerWorkNotesArguments) -> ToolExecution:
        try:
            since = _parse_optional_iso(arguments.since_iso)
            until = _clamp_until(_parse_optional_iso(arguments.until_iso))
            if since is not None and until is not None and since > until:
                return ToolExecution(result=ToolExecutionResult(status="succeeded", tool_result={"notes": []}))
            rows = await work_note_service.list_notes_for_background(
                owner_employee_id,
                query=arguments.query,
                category=arguments.category,
                since=since,
                until=until,
                max_updated_at=safe_cutoff,
                include_withdrawn=arguments.include_withdrawn,
                limit=arguments.limit,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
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
                                "supersedes_note_id": n.supersedes_note_id,
                                "withdrawn_at": n.withdrawn_at.isoformat() if n.withdrawn_at else None,
                                "created_at": n.created_at.isoformat(),
                                "updated_at": n.updated_at.isoformat(),
                            }
                            for n in rows
                        ]
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_inspect_work_note(arguments: InspectOwnerWorkNoteArguments) -> ToolExecution:
        try:
            note_slice = await work_note_service.inspect_note_for_background(
                owner_employee_id,
                note_id=arguments.note_id,
                start_line=arguments.start_line,
                end_line=arguments.end_line,
                cutoff_at=safe_cutoff,
            )
            note = note_slice.note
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
                        "category": note.category,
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

    async def exec_read_relays(arguments: ReadOwnerRelaysArguments) -> ToolExecution:
        try:
            status_filter = arguments.status.strip() if arguments.status and arguments.status.strip() else None
            if status_filter is not None and status_filter not in VALID_RELAY_STATUSES:
                raise ValueError(f"非法状态过滤：{status_filter}")
            since = _parse_optional_iso(arguments.since_iso)
            until = _clamp_until(_parse_optional_iso(arguments.until_iso))
            if since is not None and until is not None and since > until:
                return ToolExecution(result=ToolExecutionResult(status="succeeded", tool_result={"relays": []}))
            rows = await relay_repo.list_for_owner_readonly(
                owner_employee_id,
                direction=arguments.direction,
                status_filter=status_filter,  # type: ignore[arg-type]
                query=arguments.query,
                since=since,
                until=until,
                limit=arguments.limit,
            )
            name_cache: dict[str, str] = {}
            payload = []
            for r in rows:
                is_out = r.from_employee_id == owner_employee_id
                cp_id = r.to_employee_id if is_out else r.from_employee_id
                if cp_id not in name_cache:
                    emp = await employee_repo.get_by_id(cp_id)
                    name_cache[cp_id] = emp.display_name if emp is not None else cp_id
                payload.append(
                    {
                        "relay_id": r.relay_id,
                        "correlation_id": r.correlation_id,
                        "direction": "outbound" if is_out else "inbound",
                        "counterpart_name": name_cache[cp_id],
                        "intent": r.intent,
                        "status": r.status,
                        "summary": r.summary,
                        "reply_summary": r.reply_summary,
                        "created_at": r.created_at.isoformat(),
                    }
                )
            return ToolExecution(result=ToolExecutionResult(status="succeeded", tool_result={"relays": payload}))
        except Exception as exc:
            return error_execution(exc)

    async def exec_list_artifacts(arguments: ListOwnerArtifactsArguments) -> ToolExecution:
        try:
            rows = await artifact_service.list_artifacts_for_background(
                owner_employee_id,
                include_withdrawn=arguments.include_withdrawn,
                limit=arguments.limit,
            )
            if safe_cutoff is not None:
                rows = [a for a in rows if ensure_utc_datetime(a.created_at) <= safe_cutoff]  # type: ignore[operator]
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "artifacts": [
                            {
                                "artifact_id": a.artifact_id,
                                "filename": a.filename,
                                "mime_type": a.mime_type,
                                "size_bytes": a.size_bytes,
                                "sensitivity_level": a.sensitivity_level,
                                "visibility": a.visibility,
                                "withdrawn_at": a.withdrawn_at.isoformat() if a.withdrawn_at else None,
                                "created_at": a.created_at.isoformat(),
                            }
                            for a in rows
                        ]
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_inspect_artifact(arguments: InspectOwnerArtifactArguments) -> ToolExecution:
        try:
            if safe_cutoff is not None or not allow_inspect_sensitive_artifacts:
                meta = await artifact_service.get_artifact_meta_for_background(
                    owner_employee_id,
                    arguments.artifact_id,
                    include_withdrawn=False,
                )
                if meta is None or (safe_cutoff is not None and ensure_utc_datetime(meta.created_at) > safe_cutoff):  # type: ignore[operator]
                    raise ValueError("原件不存在、已删除、晚于冻结边界或无权限访问。")
                if not allow_inspect_sensitive_artifacts and (
                    meta.sensitivity_level == "sensitive" or meta.visibility != "shareable"
                ):
                    raise ValueError("矿工冻结分身禁止读取隐藏或敏感原件正文，请交由调查员受控工具按脱敏规则核查。")
            data = await artifact_service.inspect_artifact_for_background(
                owner_employee_id,
                arguments.artifact_id,
                offset=arguments.offset,
                max_chars=arguments.max_chars,
            )
            if (
                on_sensitive_chunk_read is not None
                and (data.get("sensitivity_level") == "sensitive" or data.get("visibility") != "shareable")
                and data.get("is_text")
                and data.get("content_chunk")
            ):
                on_sensitive_chunk_read(
                    owner_employee_id,
                    arguments.artifact_id,
                    int(data.get("offset") or 0),
                    str(data["content_chunk"]),
                )
            return ToolExecution(result=ToolExecutionResult(status="succeeded", tool_result=data))
        except Exception as exc:
            return error_execution(exc)

    async def exec_list_guidance(arguments: ListActiveGuidanceNotesArguments) -> ToolExecution:
        try:
            total_active = await guidance_service.count_active(owner_employee_id)
            rows = await guidance_service.list_active(owner_employee_id, limit=arguments.limit)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "active_count": total_active,
                        "returned_count": len(rows),
                        "max_active": guidance_max_active,
                        "notes": [
                            {
                                "guidance_id": g.guidance_id,
                                "topic": g.topic,
                                "guidance_text": g.guidance_text,
                                "source_event_id": g.source_event_id,
                                "expires_at": g.expires_at.isoformat() if g.expires_at else None,
                            }
                            for g in rows
                        ],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    base_tools: list[RegisteredTool] = [
        RegisteredTool(
            name="read_owner_work_notes",
            description=tool_description_from_model(ReadOwnerWorkNotesArguments),
            arguments_model=ReadOwnerWorkNotesArguments,
            handler=keep_workspace,
            executor=exec_read_work_notes,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_owner_work_notes),),
        ),
        RegisteredTool(
            name="inspect_owner_work_note",
            description=tool_description_from_model(InspectOwnerWorkNoteArguments),
            arguments_model=InspectOwnerWorkNoteArguments,
            handler=keep_workspace,
            executor=exec_inspect_work_note,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_inspect_work_note),),
        ),
        RegisteredTool(
            name="read_owner_relays",
            description=tool_description_from_model(ReadOwnerRelaysArguments),
            arguments_model=ReadOwnerRelaysArguments,
            handler=keep_workspace,
            executor=exec_read_relays,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_owner_relays),),
        ),
        RegisteredTool(
            name="list_owner_artifacts",
            description=tool_description_from_model(ListOwnerArtifactsArguments),
            arguments_model=ListOwnerArtifactsArguments,
            handler=keep_workspace,
            executor=exec_list_artifacts,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_list_artifacts),),
        ),
        RegisteredTool(
            name="inspect_owner_artifact",
            description=tool_description_from_model(InspectOwnerArtifactArguments),
            arguments_model=InspectOwnerArtifactArguments,
            handler=keep_workspace,
            executor=exec_inspect_artifact,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_inspect_artifact),),
        ),
        RegisteredTool(
            name="list_active_guidance_notes",
            description=tool_description_from_model(ListActiveGuidanceNotesArguments),
            arguments_model=ListActiveGuidanceNotesArguments,
            handler=keep_workspace,
            executor=exec_list_guidance,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_active_guidance_feedback),),
        ),
    ]
    if allow_write_guidance:
        base_tools.append(
            build_leave_guidance_note_tool(
                owner_employee_id=owner_employee_id,
                guidance_service=guidance_service,
                default_source_event_id=default_source_event_id,
            )
        )
    return tuple(base_tools)


def build_background_guidance_tools(
    *,
    guidance_service: GuidanceNoteService,
    guidance_max_active: int = 5,
) -> tuple[RegisteredTool, ...]:
    """供后台事件挖掘直接挂载的小纸条工具工厂，无需先开启冻结分身。"""

    async def exec_list_emp_guidance(arguments: ListEmployeeGuidanceNotesArguments) -> ToolExecution:
        try:
            emp_id = arguments.employee_id.strip()
            if not emp_id:
                raise ValueError("employee_id 不能为空")
            total_active = await guidance_service.count_active(emp_id)
            rows = await guidance_service.list_active(emp_id, limit=arguments.limit)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "employee_id": emp_id,
                        "active_count": total_active,
                        "returned_count": len(rows),
                        "max_active": guidance_max_active,
                        "notes": [
                            {
                                "guidance_id": g.guidance_id,
                                "topic": g.topic,
                                "guidance_text": g.guidance_text,
                                "source_event_id": g.source_event_id,
                                "idempotency_key": g.idempotency_key,
                                "expires_at": g.expires_at.isoformat() if g.expires_at else None,
                            }
                            for g in rows
                        ],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_leave_emp_guidance(arguments: LeaveEmployeeGuidanceNoteArguments) -> ToolExecution:
        try:
            emp_id = arguments.employee_id.strip()
            if not emp_id:
                raise ValueError("employee_id 不能为空")
            raw_event = (arguments.source_event_id or "").strip()
            event_id = ensure_uuid_v4(raw_event, field_name="source_event_id") if raw_event else None
            idem_key = (arguments.idempotency_key or "").strip() or None
            expires_at = (
                datetime.now(timezone.utc) + timedelta(hours=arguments.ttl_hours)
                if arguments.ttl_hours is not None
                else None
            )
            record = await guidance_service.leave_note(
                emp_id,
                topic=arguments.topic,
                guidance_text=arguments.guidance_text,
                source_summary=arguments.source_summary,
                source_event_id=event_id,
                idempotency_key=idem_key,
                expires_at=expires_at,
                producer_agent="background_agent",
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "guidance_id": record.guidance_id,
                        "employee_id": record.employee_id,
                        "topic": record.topic,
                        "status": record.status,
                        "source_event_id": record.source_event_id,
                        "expires_at": record.expires_at.isoformat() if record.expires_at else None,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return (
        RegisteredTool(
            name="list_employee_guidance_notes",
            description=tool_description_from_model(ListEmployeeGuidanceNotesArguments),
            arguments_model=ListEmployeeGuidanceNotesArguments,
            handler=keep_workspace,
            executor=exec_list_emp_guidance,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_employee_guidance_list_feedback),),
        ),
        RegisteredTool(
            name="leave_employee_guidance_note",
            description=tool_description_from_model(LeaveEmployeeGuidanceNoteArguments),
            arguments_model=LeaveEmployeeGuidanceNoteArguments,
            handler=keep_workspace,
            executor=exec_leave_emp_guidance,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_leave_employee_guidance_feedback),),
        ),
    )
