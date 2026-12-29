"""组一 · 个人 Markdown 工作笔记与原件管理之手（9 个业务工具）：list_work_notes、read_work_note、create_work_note、edit_work_note、manage_work_note、search_work_notes、list_public_artifacts、inspect_artifact、manage_my_artifact。"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.progress import ToolProgress
from pydantic import BaseModel, ConfigDict, Field

from app.model import ArtifactVisibility, WorkNoteEditMode, WorkNoteRecord
from app.service.artifact import ArtifactService
from app.service.errors import BusinessConflictError, InvalidInputError
from app.service.work_note import WorkNoteService

from app.tool.common import (
    build_tool_guidance,
    compact_tool_json_schema,
    current_source_task_id,
    error_execution,
    fence_untrusted_text,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

NoteCategory = Literal["fact", "process", "knowhow", "decision", "todo", "other"]
NoteVisibility = Literal["private", "shareable"]

_DUPLICATE_NOTE_PATH_CODES = frozenset({"note_path_exists", "note_file_conflict"})
_EDIT_WORK_NOTE_RETRY_GUIDANCE = (
    "请先调 read_work_note 核对最新 version、总行数与原文片段；"
    "note_id 与 relative_path 必须二选一，expected_version 必填正整数。"
)
_MANAGE_WORK_NOTE_RETRY_GUIDANCE = (
    "请先调 list_work_notes 或 read_work_note 确认最新 expected_version；"
    "move 必填 new_relative_path 并省略 visibility，set_visibility 必填 visibility 并省略 new_relative_path，"
    "delete 请同时省略两者。"
)
_MANAGE_ARTIFACT_RETRY_GUIDANCE = (
    "请先调 recall_my_context 确认本人未删除的 artifact_id；"
    "action='set_visibility' 必填 visibility（private 或 shareable），"
    "action='delete' 请省略 visibility 且仅在主人明确指向具体文件时调用。"
)


def _note_index_payload(note: WorkNoteRecord) -> dict[str, Any]:
    return {
        "relative_path": note.relative_path,
        "note_id": note.note_id,
        "title": note.title,
        "description": note.description,
        "visibility": note.visibility,
        "category": note.category,
        "line_count": note.line_count,
        "version": note.version,
        "updated_at": note.updated_at.isoformat(),
    }


def _format_numbered_lines(lines: tuple[tuple[int, str], ...]) -> str:
    return "\n".join(f"{lineno}: {line_text}" for lineno, line_text in lines)


class ListWorkNotesArguments(BaseModel):
    """当你需要浏览本人 Markdown 工作笔记目录索引时，使用这个工具。返路径、编号、摘要与版本（不含正文）；需读正文再调 read_work_note。优先先查目录避免重复建档。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    dir_prefix: str | None = Field(
        default=None,
        max_length=512,
        description="目录前缀；省略不滤。",
    )
    visibility: Literal["private", "shareable", "all"] = Field(
        default="all",
        description="private/shareable/all(默认)。",
    )
    category: str | None = Field(
        default=None,
        max_length=64,
        description="类别；省略不滤。",
    )
    tags: list[Annotated[str, Field(description="标签。")]] = Field(
        default_factory=list,
        max_length=20,
        description="标签全匹配(≤20)；省略不滤。",
    )
    limit: int = Field(
        default=30,
        ge=1,
        le=100,
        description="上限 1~100，默认 30。",
    )


class ReadWorkNoteArguments(BaseModel):
    """当你需要按行号阅读本人笔记或同事公开笔记正文时，使用这个工具。返元信息与带行号正文；编辑须带 version，读足继续或 finish_task。查同事传 note_id，与 relative_path 二选一。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    note_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="笔记 UUID；查同事公开笔记必传。",
    )
    relative_path: str | None = Field(
        default=None,
        max_length=512,
        description="本人 .md 路径；与 note_id 二选一。",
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


class CreateWorkNoteArguments(BaseModel):
    """当你需要在新主题路径创建个人 Markdown 工作笔记时，使用这个工具。返编号、路径、版本与行数；重名路径改用 read_work_note+edit_work_note。未允保 private，失败勿称已记。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    relative_path: str = Field(
        min_length=1,
        max_length=512,
        description="相对路径，须以 .md 结尾。",
    )
    description: str = Field(
        min_length=1,
        max_length=500,
        description="简明摘要(1~500 字)，供目录索引检索。",
    )
    content: str = Field(
        min_length=1,
        description="Markdown 正文；禁含凭据或隐藏原件。",
    )
    title: str | None = Field(
        default=None,
        max_length=200,
        description="标题；省略自动取首行。",
    )
    category: NoteCategory = Field(
        default="fact",
        description="fact(默认)/process/knowhow/decision/todo/other。",
    )
    tags: list[Annotated[str, Field(description="标签。")]] = Field(
        default_factory=list,
        max_length=20,
        description="标签(≤20)；省略不打。",
    )
    visibility: NoteVisibility = Field(
        default="private",
        description="private(默认)/shareable 可共享。",
    )
    idempotency_key: str | None = Field(
        default=None,
        max_length=128,
        description="可选防重键；省略自动去重。",
    )


class EditWorkNoteArguments(BaseModel):
    """当你需要原地编辑既有 Markdown 笔记正文或元数据时，使用这个工具。返新 version、路径、行数、字节与摘要。须先 read_work_note 拿 expected_version；冲突勿盲重放。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    note_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="本人笔记 UUID；与 relative_path 二选一。",
    )
    relative_path: str | None = Field(
        default=None,
        max_length=512,
        description="本人 .md 路径；与 note_id 二选一。",
    )
    expected_version: int = Field(
        ge=1,
        description="预期版本号(正整数)，取自读取或目录。",
    )
    mode: WorkNoteEditMode = Field(
        description="replace_lines/insert_before/insert_after/delete_lines/replace_snippet/update_meta。",
    )
    start_line: int | None = Field(
        default=None,
        ge=0,
        description="行编辑起始行(空文件 insert_after 可传 0)。",
    )
    end_line: int | None = Field(
        default=None,
        ge=1,
        description="replace_lines/delete_lines 结束行。",
    )
    old_text: str | None = Field(
        default=None,
        description="replace_snippet 必填唯一命中旧片段。",
    )
    new_text: str | None = Field(
        default=None,
        description="行增改或片段替换的新文本。",
    )
    title: str | None = Field(
        default=None,
        max_length=200,
        description="可选更新标题。",
    )
    description: str | None = Field(
        default=None,
        max_length=500,
        description="可选更新摘要。",
    )
    category: NoteCategory | None = Field(
        default=None,
        description="可选更新类别。",
    )
    tags: list[Annotated[str, Field(description="标签。")]] | None = Field(
        default=None,
        max_length=20,
        description="可选整组替换标签(≤20)。",
    )


class ManageWorkNoteArguments(BaseModel):
    """当你需要移动/重命名、切换可见性或删除本人工作笔记时，使用这个工具。move 保 note_id 不变，set_visibility 改公开/隐藏，delete 幂等删盘留墓碑。须带 expected_version。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    note_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="本人笔记 UUID；与 relative_path 二选一。",
    )
    relative_path: str | None = Field(
        default=None,
        max_length=512,
        description="本人 .md 路径；与 note_id 二选一。",
    )
    action: Literal["move", "set_visibility", "delete"] = Field(
        description="move 移动/set_visibility 改可见性/delete 删除。",
    )
    expected_version: int = Field(
        ge=1,
        description="预期版本号(正整数)，取自读取或目录。",
    )
    new_relative_path: str | None = Field(
        default=None,
        max_length=512,
        description="move 必填新 .md 路径；其余省略。",
    )
    visibility: NoteVisibility | None = Field(
        default=None,
        description="set_visibility 必填 private/shareable；其余省略。",
    )


class SearchWorkNotesArguments(BaseModel):
    """当你需要按关键词检索本人笔记或全公司公开笔记（含正文行号）时，使用这个工具。返路径、编号、摘要与命中行片段；需完整内容再调 read_work_note。无命中勿编造。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    query: str = Field(
        min_length=1,
        max_length=200,
        description="关键词(1~200 字)。",
    )
    scope: Literal["mine", "company_public"] = Field(
        default="mine",
        description="mine 本人(默认)/company_public 全公司公开。",
    )
    dir_prefix: str | None = Field(
        default=None,
        max_length=512,
        description="目录前缀；省略不滤。",
    )
    category: str | None = Field(
        default=None,
        max_length=64,
        description="类别；省略不滤。",
    )
    owner_name: str | None = Field(
        default=None,
        max_length=64,
        description="仅 company_public 按姓名/别名过滤。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=50,
        description="上限 1~50，默认 20。",
    )


class ManageMyArtifactArguments(BaseModel):
    """当你需要调整本人原件可见性或永久删除本人原件时，使用这个工具。返原件编号、文件名与当前状态；随后继续或调 finish_task。未知编号先 recall_my_context；改可见性必填 visibility，删除须主人明确指向具体文件。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    artifact_id: str = Field(
        min_length=36,
        max_length=36,
        description="本人原件 UUID（附件或 recall_my_context）。",
    )
    action: Literal["set_visibility", "delete"] = Field(
        description="set_visibility 改可见性/delete 永久删除。",
    )
    visibility: ArtifactVisibility | None = Field(
        default=None,
        description="set_visibility 必填 private/shareable；delete 省略。",
    )


class ListPublicArtifactsArguments(BaseModel):
    """当你需要按文件名、归属人姓名/别名或 ID 检索全公司公开原件时，使用这个工具。返元数据与转换状态；随后调 inspect_artifact 读文本或 view_artifact_pdf 逐页查看。仅返未删 shareable，失败勿编造。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    query: str | None = Field(
        default=None,
        max_length=200,
        description="文件名关键词；省略不滤。",
    )
    owner_name: str | None = Field(
        default=None,
        max_length=64,
        description="归属人姓名/别名；省略不滤。",
    )
    owner_employee_id: str | None = Field(
        default=None,
        max_length=64,
        description="归属人 ID；省略不滤。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="上限 1~100，默认 20。",
    )


class InspectArtifactArguments(BaseModel):
    """当你需要分段查看本人原件或同事公开原件摘录与可见性时，使用这个工具。返归属人、文件名、段号与摘录（非文本仅首段元信息，非纯文本或带版式/图文原件若已转标准 PDF 请改用 view_artifact_pdf 逐页查看）；默认单段 2000 字，中文长文按需传较小 max_chars 并保持同段长递增 chunk_index 续读，读足收口。private 禁外泄，失败勿臆测。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    artifact_id: str = Field(
        min_length=36,
        max_length=36,
        description="原件 UUID（附件/recall_my_context/list_public_artifacts）。",
    )
    chunk_index: int = Field(
        default=1,
        ge=1,
        description="段号从 1 起；续读保持同一 max_chars；非文本仅 1。",
    )
    max_chars: int = Field(
        default=2000,
        ge=200,
        le=4000,
        description="单段字数 200~4000(默认 2000)；续读保同值。",
    )


def _render_list_work_notes_feedback(
    _arguments: ListWorkNotesArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("浏览工作笔记目录", execution)
    items = execution.result.tool_result.get("items") or []
    if not items:
        return with_feedback(execution, "### 工作笔记目录\n- 查询已完成，当前无匹配的工作笔记。")
    lines = [f"### 工作笔记目录（共 {len(items)} 条，仅轻索引）"]
    for idx, item in enumerate(items, 1):
        if not isinstance(item, dict):
            continue
        lines.append(
            f"{idx}. [{item.get('visibility')}] `{sanitize_inline(str(item.get('relative_path') or ''))}` "
            f"(`{item.get('note_id')}`) | {item.get('category')} | v{item.get('version')} | "
            f"{item.get('line_count')} 行 | UTC {item.get('updated_at')}\n"
            f"   - 标题：{sanitize_inline(str(item.get('title') or ''), max_len=100)} "
            f"| 摘要：{sanitize_inline(str(item.get('description') or ''), max_len=200)}"
        )
    lines.append("- 提示：需读正文请传 `note_id` 或 `relative_path` 调 `read_work_note`。")
    return with_feedback(execution, "\n".join(lines))


def _render_read_work_note_feedback(
    _arguments: ReadWorkNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查阅工作笔记", execution)
    payload = execution.result.tool_result
    visibility = str(payload.get("visibility") or "private")
    vis_label = (
        "隐藏（private，仅本人可见，严禁跨同事外泄）"
        if visibility == "private"
        else "公开（shareable，允许跨同事检索与引用）"
    )
    owner_name = sanitize_inline(str(payload.get("owner_display_name") or ""))
    owner_part = f" | 归属：{owner_name}" if owner_name else ""
    total_lines = int(payload.get("total_lines") or 0)
    start_line = int(payload.get("start_line") or 1)
    end_line = int(payload.get("end_line") or 0)
    more_hint = (
        f"（后文尚有内容，可传 start_line={end_line + 1} 续读）"
        if payload.get("has_more")
        else "（已读至末行）"
    )
    body = str(payload.get("content") or "") if total_lines > 0 else "(空文件)"
    text = (
        f"### 工作笔记正文\n"
        f"- 路径：`{sanitize_inline(str(payload.get('relative_path') or ''))}` | 编号：`{payload.get('note_id')}` "
        f"| v{payload.get('version')}{owner_part}\n"
        f"- 标题：{sanitize_inline(str(payload.get('title') or ''), max_len=120)}\n"
        f"- 摘要：{sanitize_inline(str(payload.get('description') or ''), max_len=240)}\n"
        f"- 行范围：{start_line}-{end_line} / 共 {total_lines} 行 {more_hint}\n"
        f"- 可见性：{vis_label}\n\n"
        f"{fence_untrusted_text(body)}"
    )
    return with_feedback(execution, text)


def _render_create_work_note_feedback(
    _arguments: CreateWorkNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("创建工作笔记", execution)
    payload = execution.result.tool_result
    header = "### 工作笔记已存在（未重复创建）" if payload.get("deduplicated") else "### 已创建工作笔记"
    return with_feedback(
        execution,
        f"{header}\n"
        f"- 路径：`{sanitize_inline(str(payload.get('relative_path') or ''))}` | 编号：`{payload.get('note_id')}`\n"
        f"- 类别：{payload.get('category')} | 可见性：{payload.get('visibility')} | "
        f"版本：v{payload.get('version')} | {payload.get('line_count')} 行 / {payload.get('size_bytes')} 字节\n"
        f"- 摘要：{sanitize_inline(str(payload.get('description') or ''), max_len=240)}",
    )


def _render_edit_work_note_feedback(
    _arguments: EditWorkNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("更新工作笔记", execution)
    payload = execution.result.tool_result
    return with_feedback(
        execution,
        f"### 已更新工作笔记\n"
        f"- 路径：`{sanitize_inline(str(payload.get('relative_path') or ''))}` | 编号：`{payload.get('note_id')}`\n"
        f"- 新版本：v{payload.get('version')} | {payload.get('line_count')} 行 / {payload.get('size_bytes')} 字节\n"
        f"- 摘要：{sanitize_inline(str(payload.get('description') or ''), max_len=240)}",
    )


def _render_manage_work_note_feedback(
    _arguments: ManageWorkNoteArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("整理工作笔记", execution)
    payload = execution.result.tool_result
    action = payload.get("action")
    if action == "move":
        return with_feedback(
            execution,
            f"### 已移动工作笔记\n"
            f"- 笔记编号（保持不变）：`{payload.get('note_id')}`\n"
            f"- 新路径：`{sanitize_inline(str(payload.get('relative_path') or ''))}` | 版本：v{payload.get('version')}",
        )
    if action == "set_visibility":
        vis = str(payload.get("visibility") or "private")
        vis_label = "公开（shareable，可被同事与团队检索引用）" if vis == "shareable" else "隐藏（private，仅自己可见）"
        return with_feedback(
            execution,
            f"### 已调整工作笔记可见性\n"
            f"- 路径：`{sanitize_inline(str(payload.get('relative_path') or ''))}` | 编号：`{payload.get('note_id')}`\n"
            f"- 当前可见性：{vis_label} | 版本：v{payload.get('version')}",
        )
    if payload.get("no_change"):
        return with_feedback(
            execution,
            f"### 笔记已处于删除状态（无需重复操作）\n"
            f"- 笔记编号：`{payload.get('note_id')}` | 删除时间（UTC）：{payload.get('withdrawn_at')}",
        )
    return with_feedback(
        execution,
        f"### 已删除工作笔记\n"
        f"- 笔记编号：`{payload.get('note_id')}` | 删除时间（UTC）：{payload.get('withdrawn_at')}\n"
        f"- 说明：已逻辑撤回留墓碑并清理磁盘文件，不再参与后续召回与共享。",
    )


def _render_search_work_notes_feedback(
    _arguments: SearchWorkNotesArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("检索工作笔记", execution)
    items = execution.result.tool_result.get("items") or []
    scope_label = "全公司公开" if execution.result.tool_result.get("scope") == "company_public" else "本人"
    if not items:
        return with_feedback(execution, f"### 工作笔记检索结果（{scope_label}）\n- 查询已完成，无匹配笔记。")
    lines = [f"### 工作笔记检索结果（{scope_label}，共 {len(items)} 条）"]
    for idx, item in enumerate(items, 1):
        if not isinstance(item, dict):
            continue
        owner = sanitize_inline(str(item.get("owner_display_name") or ""))
        owner_part = f" | 归属：{owner}" if owner else ""
        lines.append(
            f"{idx}. [{item.get('visibility')}] `{sanitize_inline(str(item.get('relative_path') or ''))}` "
            f"(`{item.get('note_id')}`){owner_part} | v{item.get('version')}\n"
            f"   - 摘要：{sanitize_inline(str(item.get('description') or ''), max_len=180)}"
        )
        matches = item.get("matches") or []
        for match in matches:
            if isinstance(match, dict):
                lines.append(
                    f"   - L{match.get('line')}: {sanitize_inline(str(match.get('snippet') or ''), max_len=160)}"
                )
    lines.append("- 提示：需查看完整内容请调 `read_work_note`（同事公开笔记传 `note_id`）。")
    return with_feedback(execution, "\n".join(lines))


def _render_list_public_artifacts_feedback(
    _arguments: ListPublicArtifactsArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("检索公开原件", execution)
    items = execution.result.tool_result.get("items") or []
    if not items:
        return with_feedback(execution, "### 全公司公开原件列表\n- 查询已完成，当前无匹配的公开原件。")
    lines = [f"### 全公司公开原件列表（共 {len(items)} 件）"]
    for idx, item in enumerate(items, 1):
        if not isinstance(item, dict):
            continue
        dept = sanitize_inline(str(item.get("owner_department") or "")) or "未标部门"
        render_status = str(item.get("render_status") or "skipped")
        page_count = item.get("rendered_page_count")
        render_suffix = ""
        if render_status == "ready":
            if isinstance(page_count, int) and not isinstance(page_count, bool) and page_count > 0:
                render_suffix = f" | PDF就绪({page_count}页)"
            else:
                render_suffix = " | PDF就绪"
        elif render_status == "pending":
            render_suffix = " | PDF转换中"
        lines.append(
            f"{idx}. `{item.get('artifact_id')}` {sanitize_inline(str(item.get('filename') or ''))} "
            f"| 归属：{sanitize_inline(str(item.get('owner_display_name') or ''))}（{dept}）"
            f"| 类型：{item.get('mime_type')} | {item.get('size_bytes')} 字节{render_suffix}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_inspect_feedback(
    _arguments: InspectArtifactArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查看原件内容", execution)
    payload = execution.result.tool_result
    visibility = str(payload.get("visibility") or "private")
    warning = (
        "隐藏（private，仅本人可见，严禁在跨同事协同中引用或外泄此原件内容）"
        if visibility == "private"
        else "公开（shareable，允许跨同事协同检索与引用）"
    )
    owner_name = sanitize_inline(str(payload.get("owner_display_name") or payload.get("owner_employee_id") or ""))
    owner_dept = sanitize_inline(str(payload.get("owner_department") or ""))
    owner_label = f"{owner_name}（{owner_dept}）" if owner_dept else owner_name
    excerpt = str(payload.get("content_excerpt") or "")
    truncated_hint = "（后文尚有内容，可增大 chunk_index 继续查看）" if payload.get("truncated") else "（已读至末段）"
    text = (
        f"### 原件分段内容\n"
        f"- 文件名：{sanitize_inline(str(payload.get('filename') or ''))}\n"
        f"- 归属人：{owner_label} | 原件编号：`{payload.get('artifact_id')}` | 类型：{payload.get('mime_type')}\n"
        f"- 分段：第 {payload.get('chunk_index')} / {payload.get('total_chunks')} 段 {truncated_hint}\n"
        f"- 可见性：{warning}\n\n"
        f"{fence_untrusted_text(excerpt)}"
    )
    return with_feedback(execution, text)


def _render_manage_artifact_feedback(
    _arguments: ManageMyArtifactArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("管理个人原件", execution)
    payload = execution.result.tool_result
    filename = sanitize_inline(str(payload.get("filename") or ""))
    if payload.get("action") == "delete":
        if payload.get("no_change"):
            return with_feedback(
                execution,
                f"### 原件已处于删除状态（无需重复操作）\n"
                f"- 原件编号：`{payload.get('artifact_id')}` | 文件名：{filename}",
            )
        return with_feedback(
            execution,
            f"### 已永久删除原件\n"
            f"- 原件编号：`{payload.get('artifact_id')}` | 文件名：{filename}\n"
            f"- 说明：文件已从存储中移除，不再对任何人可见。",
        )
    vis = str(payload.get("visibility") or "private")
    vis_label = "公开（shareable，允许同事检索、阅读与引用）" if vis == "shareable" else "隐藏（private，仅自己可见）"
    return with_feedback(
        execution,
        f"### 已调整原件可见性\n"
        f"- 原件编号：`{payload.get('artifact_id')}` | 文件名：{filename}\n"
        f"- 当前可见性：{vis_label}",
    )


def build_group1_tools(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
) -> tuple[RegisteredTool, ...]:
    """构建组一 9 个工具（6 项个人 Markdown 笔记 + 3 项原件），归属主体 owner_employee_id 由服务端闭包强绑定。"""

    async def exec_list_work_notes(arguments: ListWorkNotesArguments) -> ToolExecution:
        try:
            eff_visibility: NoteVisibility | None = (
                None if arguments.visibility == "all" else arguments.visibility
            )
            items = await work_note_service.list_notes(
                owner_employee_id,
                dir_prefix=arguments.dir_prefix,
                visibility=eff_visibility,
                category=arguments.category,
                tags=arguments.tags,
                limit=arguments.limit,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "total_returned": len(items),
                        "items": [_note_index_payload(n) for n in items],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_read_work_note(arguments: ReadWorkNoteArguments) -> ToolExecution:
        try:
            note_slice = await work_note_service.read_note(
                owner_employee_id,
                note_id=arguments.note_id,
                relative_path=arguments.relative_path,
                start_line=arguments.start_line,
                end_line=arguments.end_line,
            )
            note = note_slice.note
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
                        "owner_display_name": note.owner_display_name,
                        "total_lines": note_slice.total_lines,
                        "start_line": note_slice.start_line,
                        "end_line": note_slice.end_line,
                        "has_more": note_slice.has_more,
                        "content": _format_numbered_lines(note_slice.lines),
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_create_work_note(arguments: CreateWorkNoteArguments) -> ToolExecution:
        try:
            res = await work_note_service.create_note(
                owner_employee_id,
                relative_path=arguments.relative_path,
                description=arguments.description,
                content=arguments.content,
                title=arguments.title,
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
                        "relative_path": note.relative_path,
                        "title": note.title,
                        "description": note.description,
                        "category": note.category,
                        "visibility": note.visibility,
                        "version": note.version,
                        "line_count": note.line_count,
                        "size_bytes": note.size_bytes,
                        "created_at": note.created_at.isoformat(),
                        "deduplicated": res.deduplicated,
                    },
                )
            )
        except BusinessConflictError as exc:
            if exc.code in _DUPLICATE_NOTE_PATH_CODES:
                next_step = (
                    "该路径已存在笔记，请改用 read_work_note 查看最新内容与版本后再用 "
                    "edit_work_note 更新，或更换新的 relative_path。"
                )
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="failed",
                        failure_mode="correctable",
                        tool_result={
                            "code": exc.code,
                            "reason": exc.message,
                            "next_step": next_step,
                        },
                        system_guidence=[
                            build_tool_guidance(
                                kind="invalid_action",
                                reason=exc.message,
                                required_action=next_step,
                            )
                        ],
                    )
                )
            return error_execution(exc)
        except Exception as exc:
            return error_execution(exc)

    async def exec_edit_work_note(arguments: EditWorkNoteArguments) -> ToolExecution:
        try:
            updated = await work_note_service.edit_note(
                owner_employee_id,
                note_id=arguments.note_id,
                relative_path=arguments.relative_path,
                expected_version=arguments.expected_version,
                mode=arguments.mode,
                start_line=arguments.start_line,
                end_line=arguments.end_line,
                old_text=arguments.old_text,
                new_text=arguments.new_text,
                title=arguments.title,
                description=arguments.description,
                category=arguments.category,
                tags=arguments.tags,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "note_id": updated.note_id,
                        "relative_path": updated.relative_path,
                        "title": updated.title,
                        "description": updated.description,
                        "category": updated.category,
                        "visibility": updated.visibility,
                        "version": updated.version,
                        "line_count": updated.line_count,
                        "size_bytes": updated.size_bytes,
                        "updated_at": updated.updated_at.isoformat(),
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_manage_work_note(arguments: ManageWorkNoteArguments) -> ToolExecution:
        try:
            if arguments.action == "move":
                if arguments.visibility is not None:
                    raise InvalidInputError(
                        "visibility_not_allowed",
                        "action='move' 时请省略 visibility。",
                    )
                if not arguments.new_relative_path or not arguments.new_relative_path.strip():
                    raise InvalidInputError(
                        "new_relative_path_required",
                        "action='move' 时必须提供 new_relative_path。",
                    )
                moved = await work_note_service.move_note(
                    owner_employee_id,
                    note_id=arguments.note_id,
                    relative_path=arguments.relative_path,
                    expected_version=arguments.expected_version,
                    new_relative_path=arguments.new_relative_path,
                )
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "note_id": moved.note_id,
                            "action": "move",
                            "relative_path": moved.relative_path,
                            "version": moved.version,
                            "visibility": moved.visibility,
                            "description": moved.description,
                        },
                    )
                )
            if arguments.action == "set_visibility":
                if arguments.new_relative_path is not None:
                    raise InvalidInputError(
                        "new_relative_path_not_allowed",
                        "action='set_visibility' 时请省略 new_relative_path。",
                    )
                if arguments.visibility is None:
                    raise InvalidInputError(
                        "visibility_required",
                        "action='set_visibility' 时必须提供 visibility（private 或 shareable）。",
                    )
                updated = await work_note_service.update_visibility(
                    owner_employee_id,
                    note_id=arguments.note_id,
                    relative_path=arguments.relative_path,
                    visibility=arguments.visibility,
                    expected_version=arguments.expected_version,
                )
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "note_id": updated.note_id,
                            "action": "set_visibility",
                            "relative_path": updated.relative_path,
                            "visibility": updated.visibility,
                            "version": updated.version,
                        },
                    )
                )
            if arguments.new_relative_path is not None:
                raise InvalidInputError(
                    "new_relative_path_not_allowed",
                    "action='delete' 时请省略 new_relative_path。",
                )
            if arguments.visibility is not None:
                raise InvalidInputError(
                    "visibility_not_allowed",
                    "action='delete' 时请省略 visibility。",
                )
            res = await work_note_service.delete_note(
                owner_employee_id,
                note_id=arguments.note_id,
                relative_path=arguments.relative_path,
                expected_version=arguments.expected_version,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "note_id": res.record_id,
                        "action": "delete",
                        "withdrawn_at": res.withdrawn_at.isoformat(),
                        "version": res.version,
                        "deleted": True,
                        "no_change": res.no_change,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_search_work_notes(arguments: SearchWorkNotesArguments) -> ToolExecution:
        try:
            hits = await work_note_service.search_notes(
                owner_employee_id,
                query=arguments.query,
                scope=arguments.scope,
                dir_prefix=arguments.dir_prefix,
                category=arguments.category,
                owner_name=arguments.owner_name,
                limit=arguments.limit,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "scope": arguments.scope,
                        "total_matched": len(hits),
                        "items": [
                            {
                                "relative_path": hit.note.relative_path,
                                "note_id": hit.note.note_id,
                                "title": hit.note.title,
                                "description": hit.note.description,
                                "visibility": hit.note.visibility,
                                "category": hit.note.category,
                                "owner_display_name": hit.note.owner_display_name,
                                "version": hit.note.version,
                                "line_count": hit.note.line_count,
                                "matched_in_meta": hit.matched_in_meta,
                                "matches": [
                                    {"line": lineno, "snippet": snippet}
                                    for lineno, snippet in hit.matches
                                ],
                            }
                            for hit in hits
                        ],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_list_public_artifacts(arguments: ListPublicArtifactsArguments) -> ToolExecution:
        try:
            items = await artifact_service.list_public_artifacts(
                query=arguments.query,
                owner_name=arguments.owner_name,
                owner_employee_id=arguments.owner_employee_id,
                limit=arguments.limit,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "total_matched": len(items),
                        "items": [
                            {
                                "artifact_id": a.artifact_id,
                                "filename": a.filename,
                                "owner_employee_id": a.employee_id,
                                "owner_display_name": a.owner_display_name,
                                "owner_department": a.owner_department,
                                "mime_type": a.mime_type,
                                "size_bytes": a.size_bytes,
                                "render_status": a.render_status,
                                "rendered_page_count": a.rendered_page_count,
                                "updated_at": a.updated_at.isoformat(),
                            }
                            for a in items
                        ],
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
                        "owner_employee_id": chunk.owner_employee_id,
                        "owner_display_name": chunk.owner_display_name,
                        "owner_department": chunk.owner_department,
                        "filename": chunk.filename,
                        "mime_type": chunk.mime_type,
                        "visibility": chunk.visibility,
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

    async def exec_manage_my_artifact(arguments: ManageMyArtifactArguments) -> ToolExecution:
        try:
            if arguments.action == "set_visibility":
                if arguments.visibility is None:
                    raise InvalidInputError(
                        "visibility_required",
                        "action='set_visibility' 时必须提供 visibility（private 或 shareable）。",
                    )
                updated = await artifact_service.update_visibility(
                    owner_employee_id,
                    artifact_id=arguments.artifact_id,
                    visibility=arguments.visibility,
                )
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "artifact_id": updated.artifact_id,
                            "filename": updated.filename,
                            "action": "set_visibility",
                            "visibility": updated.visibility,
                            "no_change": False,
                        },
                    )
                )
            if arguments.visibility is not None:
                raise InvalidInputError(
                    "visibility_not_allowed",
                    "action='delete' 时请省略 visibility。",
                )
            deleted_rec, no_change = await artifact_service.delete_artifact(
                owner_employee_id,
                artifact_id=arguments.artifact_id,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "artifact_id": deleted_rec.artifact_id,
                        "filename": deleted_rec.filename,
                        "action": "delete",
                        "deleted": True,
                        "no_change": no_change,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return (
        RegisteredTool(
            name="list_work_notes",
            description=tool_description_from_model(ListWorkNotesArguments),
            arguments_model=ListWorkNotesArguments,
            handler=keep_workspace,
            executor=exec_list_work_notes,
            return_types=("ordinary",),
            progress=ToolProgress(type="local-search", message="正在浏览工作笔记目录"),
            hooks=(FeedbackOnlyHook(_render_list_work_notes_feedback),),
        ),
        RegisteredTool(
            name="read_work_note",
            description=tool_description_from_model(ReadWorkNoteArguments),
            arguments_model=ReadWorkNoteArguments,
            handler=keep_workspace,
            executor=exec_read_work_note,
            return_types=("ordinary",),
            progress=ToolProgress(type="local-search", message="正在查阅工作笔记"),
            hooks=(FeedbackOnlyHook(_render_read_work_note_feedback),),
        ),
        RegisteredTool(
            name="create_work_note",
            description=tool_description_from_model(CreateWorkNoteArguments),
            arguments_model=CreateWorkNoteArguments,
            handler=keep_workspace,
            executor=exec_create_work_note,
            return_types=("ordinary",),
            progress=ToolProgress(type="thinking", message="正在创建工作笔记"),
            hooks=(FeedbackOnlyHook(_render_create_work_note_feedback),),
        ),
        RegisteredTool(
            name="edit_work_note",
            description=tool_description_from_model(EditWorkNoteArguments),
            arguments_model=EditWorkNoteArguments,
            handler=keep_workspace,
            executor=exec_edit_work_note,
            return_types=("ordinary",),
            progress=ToolProgress(type="thinking", message="正在更新工作笔记"),
            retry_guidance=_EDIT_WORK_NOTE_RETRY_GUIDANCE,
            hooks=(FeedbackOnlyHook(_render_edit_work_note_feedback),),
        ),
        RegisteredTool(
            name="manage_work_note",
            description=tool_description_from_model(ManageWorkNoteArguments),
            arguments_model=ManageWorkNoteArguments,
            handler=keep_workspace,
            executor=exec_manage_work_note,
            return_types=("ordinary",),
            progress=ToolProgress(type="thinking", message="正在整理工作笔记"),
            retry_guidance=_MANAGE_WORK_NOTE_RETRY_GUIDANCE,
            hooks=(FeedbackOnlyHook(_render_manage_work_note_feedback),),
        ),
        RegisteredTool(
            name="search_work_notes",
            description=tool_description_from_model(SearchWorkNotesArguments),
            arguments_model=SearchWorkNotesArguments,
            handler=keep_workspace,
            executor=exec_search_work_notes,
            return_types=("ordinary",),
            progress=ToolProgress(type="local-search", message="正在检索工作笔记"),
            hooks=(FeedbackOnlyHook(_render_search_work_notes_feedback),),
        ),
        RegisteredTool(
            name="list_public_artifacts",
            description=tool_description_from_model(ListPublicArtifactsArguments),
            arguments_model=ListPublicArtifactsArguments,
            handler=keep_workspace,
            executor=exec_list_public_artifacts,
            return_types=("ordinary",),
            progress=ToolProgress(type="local-search", message="正在检索公开文件"),
            hooks=(FeedbackOnlyHook(_render_list_public_artifacts_feedback),),
        ),
        RegisteredTool(
            name="inspect_artifact",
            description=tool_description_from_model(InspectArtifactArguments),
            arguments_model=InspectArtifactArguments,
            handler=keep_workspace,
            executor=exec_inspect_artifact,
            return_types=("ordinary",),
            progress=ToolProgress(type="local-search", message="正在查阅文件内容"),
            hooks=(FeedbackOnlyHook(_render_inspect_feedback),),
        ),
        RegisteredTool(
            name="manage_my_artifact",
            description=tool_description_from_model(ManageMyArtifactArguments),
            arguments_model=ManageMyArtifactArguments,
            handler=keep_workspace,
            executor=exec_manage_my_artifact,
            return_types=("ordinary",),
            progress=ToolProgress(type="thinking", message="正在整理文件"),
            retry_guidance=_MANAGE_ARTIFACT_RETRY_GUIDANCE,
            hooks=(FeedbackOnlyHook(_render_manage_artifact_feedback),),
        ),
    )
