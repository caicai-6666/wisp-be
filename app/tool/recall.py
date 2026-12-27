"""组三 · 个人台账精确回忆之脚（1 个业务工具）：recall_my_context（支持受限视图程序级硬覆写）。"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from pydantic import BaseModel, ConfigDict, Field

from app.service.artifact import ArtifactService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService

from .common import error_execution, keep_workspace, render_error_feedback, sanitize_inline, with_feedback


class RecallMyContextArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str | None = Field(
        default=None,
        max_length=200,
        description="可选检索关键词，匹配笔记正文与标签。",
    )
    tags: list[Annotated[str, Field(description="用于过滤笔记的单条关键词标签文本。")]] = Field(
        default_factory=list,
        max_length=20,
        description="可选标签集合过滤，仅返回同时包含全部指定标签的笔记。",
    )
    visibility: Literal["private", "shareable", "all"] = Field(
        default="all",
        description="笔记可见性过滤：private、shareable 或 all（受限评估视图中会被服务端强制覆写为 shareable）。",
    )
    include_artifacts: bool = Field(
        default=True,
        description="是否附带本人附件元数据清单（受限评估视图中会被服务端强制覆写为 false）。",
    )
    include_relays: bool = Field(
        default=True,
        description="是否附带近期本人协同流水（受限评估视图中会被服务端强制覆写为 false）。",
    )
    since_utc: datetime | None = Field(
        default=None,
        description="可选起始更新时间（UTC ISO-8601）。",
    )
    until_utc: datetime | None = Field(
        default=None,
        description="可选结束更新时间（UTC ISO-8601）。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="每类台账返回的最大条数上限。",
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

    lines.append(f"\n#### 工作笔记（{len(notes)} 条）")
    if notes:
        for idx, n in enumerate(notes, 1):
            if not isinstance(n, dict):
                continue
            lines.append(
                f"{idx}. [{n.get('visibility')}] `{n.get('note_id')}` · {n.get('category')} · UTC {n.get('updated_at')}\n"
                f"   - 要点：{sanitize_inline(str(n.get('content') or ''), max_len=300)}"
            )
    else:
        lines.append("- 无匹配工作笔记。")

    if not restricted:
        lines.append(f"\n#### 附件元数据（{len(artifacts)} 条）")
        if artifacts:
            for idx, a in enumerate(artifacts, 1):
                if not isinstance(a, dict):
                    continue
                sealed = "（隔离待审不可外泄）" if a.get("approval_status") == "pending" else ""
                lines.append(
                    f"{idx}. `{a.get('artifact_id')}` {sanitize_inline(str(a.get('filename') or ''))} "
                    f"| 状态：{a.get('approval_status')}{sealed}"
                )
        else:
            lines.append("- 无匹配或未请求附件元数据。")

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


def build_recall_my_context_tool(
    *,
    owner_employee_id: str,
    work_note_service: WorkNoteService,
    artifact_service: ArtifactService,
    relay_service: RelayService,
    restricted_shareable_only: bool = False,
) -> RegisteredTool:
    """构建 recall_my_context；受限协同评估视图中程序级硬覆写仅查 shareable 未撤回笔记。"""

    async def exec_recall(arguments: RecallMyContextArguments) -> ToolExecution:
        try:
            if restricted_shareable_only:
                effective_visibility: Literal["private", "shareable"] | None = "shareable"
                effective_artifacts = False
                effective_relays = False
            else:
                effective_visibility = None if arguments.visibility == "all" else arguments.visibility
                effective_artifacts = arguments.include_artifacts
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
                                "note_id": n.note_id,
                                "category": n.category,
                                "visibility": n.visibility,
                                "content": n.content,
                                "tags": list(n.tags),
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
                                "approval_status": a.approval_status,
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

    description = (
        "仅检索本人未撤回且明确标记为 shareable 的工作笔记（受限评估视图已硬禁用私密笔记、附件与无关协同）。"
        if restricted_shareable_only
        else "在本人权威台账中精确检索未撤回工作笔记、附件元数据与近期协同（仅本人可见，不读他人、不查图库）。"
    )
    return RegisteredTool(
        name="recall_my_context",
        description=description,
        arguments_model=RecallMyContextArguments,
        handler=keep_workspace,
        executor=exec_recall,
        return_types=("ordinary",),
        hooks=(FeedbackOnlyHook(_render_recall_feedback),),
    )
