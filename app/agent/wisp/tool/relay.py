"""组二 · Wisp-to-Wisp 协同传话之脚（5 个业务工具）：find_colleague_wisp、view_colleague_candidates、send_wisp_message、list_pending_relay、resolve_relay。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Annotated, Any, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.progress import ToolProgress
from pydantic import BaseModel, ConfigDict, Field

from app.agent.employee_finder import (
    EmployeeFinderRunner,
    FindColleagueWispArguments,
    MySQLEmployeeSearchBackend,
    ViewColleagueCandidatesArguments,
    build_foreground_colleague_search_tools,
)
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.errors import ServiceUnavailableError
from app.service.relay import RelayAction, RelayService

from app.tool.common import (
    build_tool_guidance,
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

_SEND_WISP_RETRY_GUIDANCE = (
    "请先用 find_colleague_wisp 或 view_colleague_candidates 确认唯一在职同事 ID；"
    "若为续聊须匹配父记录链路，notify 须 no_reply_needed=true，cited_artifact_ids 仅限本人公开未删原件。"
    "若已写入台账但投递未确认，严禁再次重放 send_wisp_message。"
)
_RESOLVE_RELAY_MAIN_RETRY_GUIDANCE = (
    "主会话严禁 reply_direct；请先用 list_pending_relay 核对 relay_id、status 与 version，"
    "reply_after_confirm 须主人明确确认并填 reply_summary，request_owner_review 与 close 禁传 cited_artifact_ids。"
    "若回执投递未确认，严禁重复闭环。"
)
_RESOLVE_RELAY_RESTRICTED_RETRY_GUIDANCE = (
    "仅限处置当前绑定 relay_id 且仅允许 reply_direct 或 request_owner_review；"
    "reply_direct 必须先通过 recall_my_context 引用本人未撤回 shareable 笔记或公开原件元数据（至少一项非空），"
    "若存在缺口或需拍板请直接改调 request_owner_review 并省略 cited_artifact_ids。"
)

RelayStatusFilter = Literal[
    "pending_owner_review",
    "waiting_reply",
    "answered_direct",
    "answered_confirmed",
    "closed",
]


class SendWispMessageArguments(BaseModel):
    """当你需要向已确认同事发起问询、通知或交接时，使用这个工具。返协同编号、链路、状态与跳数；成功后 finish_task，投递未确认勿重放。回复关闭用 resolve_relay，禁泄隐藏或敏感件。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    to_employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="同事 ID（find_colleague_wisp/view_colleague_candidates）。",
    )
    intent: Literal["ask", "notify", "handoff"] = Field(
        description="ask 问询/notify 通知/handoff 交接。",
    )
    summary: str = Field(
        min_length=1,
        max_length=2000,
        description="脱敏摘要；禁泄私密或隐藏件。",
    )
    expected_items: list[Annotated[str, Field(description="期望要点。")]] = Field(
        default_factory=list,
        max_length=20,
        description="回应要点(≤20)；省略不列。",
    )
    correlation_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="续聊链路 UUID；须配 parent_relay_id。",
    )
    parent_relay_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="父记录 UUID；可单传继承。",
    )
    no_reply_needed: bool | None = Field(
        default=None,
        description="notify=true，ask/handoff=false；省略自动。",
    )
    cited_artifact_ids: list[Annotated[str, Field(description="公开原件 UUID。")]] = Field(
        default_factory=list,
        max_length=20,
        description="可引荐本人未删除公开件 UUID(≤20)；省略不引。",
    )


class ListPendingRelayArguments(BaseModel):
    """当你需要查看本人跨同事协同记录或定位 relay_id 时，使用这个工具。返状态、对方、意图、编号与摘要；随后传 resolve_relay 或 finish_task。默认未关闭，查已关传 closed。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    status_filter: RelayStatusFilter | None = Field(
        default=None,
        description="状态过滤；省略仅未关闭，含 closed。",
    )
    direction: Literal["inbound", "outbound", "all"] = Field(
        default="all",
        description="inbound/outbound/all(默认)。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="上限 1~100(默认 20)。",
    )


class ResolveRelayArguments(BaseModel):
    """当你需要推进或闭环本人协同记录时，使用这个工具。返编号、链路与状态；成功后 finish_task，投递失败勿重放。主会话禁 reply_direct，回复关闭须主人确认。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    relay_id: str = Field(
        min_length=36,
        max_length=36,
        description="协同 UUID。",
    )
    action: RelayAction = Field(
        description="request_owner_review/reply_after_confirm/close；禁 reply_direct。",
    )
    reply_summary: str | None = Field(
        default=None,
        max_length=2000,
        description="reply_after_confirm 必填摘要；其他省略。",
    )
    cited_note_ids: list[Annotated[str, Field(description="笔记 UUID。")]] = Field(
        default_factory=list,
        max_length=50,
        description="本人笔记 UUID(≤50)；省略不引。",
    )
    cited_artifact_ids: list[Annotated[str, Field(description="公开原件 UUID。")]] = Field(
        default_factory=list,
        max_length=20,
        description="仅 reply_after_confirm 可引荐本人公开件 UUID(≤20)；其他动作须省略或 []。",
    )
    owner_note: str | None = Field(
        default=None,
        max_length=500,
        description="预留(不保存不展示)；省略无影响。",
    )
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="可选协同版本号（引用协同含 version 时原样传入防版本冲突）；省略按最新处理。",
    )


class RestrictedResolveRelayArguments(ResolveRelayArguments):
    """当你需要按仅可共享规则处置当前绑定来信（凭 shareable 笔记或公开原件直答或转交主人）时，使用这个工具。返最新状态；成功后直接调 finish_task。仅限当前 relay_id 且仅允许 reply_direct 或 request_owner_review，禁 reply_after_confirm/close，失败勿称完成。"""

    relay_id: str = Field(
        min_length=36,
        max_length=36,
        description="当前绑定来信的 36 位 UUID，取自本轮任务说明。",
    )
    action: RelayAction = Field(
        description="仅允许 reply_direct（凭本人未撤回 shareable 笔记或公开原件直答）或 request_owner_review（转交主人确认）；禁止 reply_after_confirm 与 close。",
    )
    reply_summary: str | None = Field(
        default=None,
        max_length=2000,
        description="action=reply_direct 时必填的脱敏回复摘要；request_owner_review 时省略或 null。",
    )
    cited_note_ids: list[Annotated[str, Field(description="本人工作笔记 36 位 UUID。")]] = Field(
        default_factory=list,
        max_length=50,
        description="action=reply_direct 时可引用的本人未撤回 shareable 笔记 UUID（≤50）；与 cited_artifact_ids 至少一项非空，取自 recall_my_context。",
    )
    cited_artifact_ids: list[Annotated[str, Field(description="本人公开原件 36 位 UUID。")]] = Field(
        default_factory=list,
        max_length=20,
        description="仅 action=reply_direct 可引荐本人未删除公开（shareable）原件 UUID（≤20），与 cited_note_ids 至少一项非空；request_owner_review 须省略或 []。",
    )
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="可选协同版本号；省略按当前最新处理。",
    )


def _format_cited_artifacts_suffix(payload: dict[str, Any]) -> str:
    cited = payload.get("cited_artifacts") or []
    if not cited:
        ids = payload.get("cited_artifact_ids") or []
        if not ids:
            return ""
        return "\n- 引荐公开原件：" + "、".join(f"`{aid}`" for aid in ids)
    parts = [
        f"{sanitize_inline(str(it.get('filename') or ''))}（`{it.get('artifact_id')}`）"
        for it in cited
        if isinstance(it, dict)
    ]
    return ("\n- 引荐公开原件：" + "、".join(parts)) if parts else ""


def _render_send_relay_feedback(
    _arguments: SendWispMessageArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("发起跨同事协同", execution)
    payload = execution.result.tool_result
    delivered_label = "已受理并异步投递" if payload.get("delivered") else "已写入台账，异步投递暂未确认"
    return with_feedback(
        execution,
        f"### 协同消息{delivered_label}\n"
        f"- 协同编号：`{payload.get('relay_id')}` | 链路：`{payload.get('correlation_id')}`\n"
        f"- 状态：{payload.get('status')} | 跳数：{payload.get('hop_count')} / {payload.get('max_hops')}"
        f"{_format_cited_artifacts_suffix(payload)}",
    )


def _render_list_relay_feedback(
    _arguments: ListPendingRelayArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查询协同列表", execution)
    payload = execution.result.tool_result
    items = payload.get("items") or []
    scope_desc = str(payload.get("scope_description") or "未关闭记录")
    if not items:
        return with_feedback(
            execution,
            f"### 协同记录列表（范围：{scope_desc}）\n- 查询已完成，当前无匹配记录。",
        )
    lines = [f"### 协同记录列表（共 {len(items)} 条，范围：{scope_desc}）"]
    for idx, item in enumerate(items, 1):
        if not isinstance(item, dict):
            continue
        lines.append(
            f"{idx}. [{item.get('status')}] 对方：{sanitize_inline(str(item.get('counterpart_name') or ''))} "
            f"| 意图：{item.get('intent')} | 编号：`{item.get('relay_id')}`\n"
            f"   - 摘要：{sanitize_inline(str(item.get('summary') or ''), max_len=160)}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_resolve_relay_feedback(
    _arguments: ResolveRelayArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("处理协同记录", execution)
    payload = execution.result.tool_result
    if payload.get("no_change"):
        return with_feedback(
            execution,
            f"### 协同已处于目标终态（无需重复操作）\n- 协同编号：`{payload.get('relay_id')}` | 状态：{payload.get('status')}",
        )
    status = str(payload.get("status") or "")
    extra = ""
    if status == "answered_direct":
        extra = "\n- 透明通知：已向主人留下本次直答记录与引用依据。"
    elif status == "pending_owner_review":
        extra = "\n- 后续：尚未回复对方，已转交主人待确认队列。"
    return with_feedback(
        execution,
        f"### 已更新协同状态\n"
        f"- 协同编号：`{payload.get('relay_id')}` | 链路：`{payload.get('correlation_id')}`\n"
        f"- 最新状态：{status}{_format_cited_artifacts_suffix(payload)}{extra}",
    )


async def _resolve_cited_artifact_summaries(
    relay_service: RelayService,
    artifact_ids: tuple[str, ...],
) -> list[dict[str, str]]:
    if not artifact_ids:
        return []
    art_svc = getattr(relay_service, "_artifact_service", None)
    if art_svc is None:
        return [{"artifact_id": aid, "filename": ""} for aid in artifact_ids]
    out: list[dict[str, str]] = []
    for aid in artifact_ids:
        meta = await art_svc.get_public_artifact_meta(aid)
        out.append({"artifact_id": aid, "filename": meta.filename if meta is not None else ""})
    return out


def build_resolve_relay_tool(
    *,
    owner_employee_id: str,
    relay_service: RelayService,
    restricted_relay_id: str | None = None,
) -> RegisteredTool:
    """构建 resolve_relay；受限评估视图中通过闭包绑定当前 relay_id。"""

    async def exec_resolve_relay(arguments: ResolveRelayArguments) -> ToolExecution:
        try:
            res = await relay_service.resolve_relay(
                owner_employee_id,
                relay_id=arguments.relay_id,
                action=arguments.action,
                reply_summary=arguments.reply_summary,
                cited_note_ids=arguments.cited_note_ids,
                cited_artifact_ids=arguments.cited_artifact_ids,
                expected_version=arguments.expected_version,
                restricted_relay_id=restricted_relay_id,
            )
            relay = res.relay
            cited_artifacts = await _resolve_cited_artifact_summaries(relay_service, relay.cited_artifact_ids)
            if (
                not res.no_change
                and arguments.action in {"reply_direct", "reply_after_confirm", "close"}
                and not res.delivered
            ):
                receipt_next_step = "台账状态已生效，请勿盲目重复闭环，请告知主人核对。"
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="failed",
                        failure_mode="failed",
                        tool_result={
                            "code": "relay_receipt_delivery_failed",
                            "relay_id": relay.relay_id,
                            "correlation_id": relay.correlation_id,
                            "status": relay.status,
                            "cited_artifact_ids": list(relay.cited_artifact_ids),
                            "cited_artifacts": cited_artifacts,
                            "committed": True,
                            "delivered": False,
                            "owner_notice_delivered": res.owner_notice_delivered,
                            "reason": "协同状态已提交台账，但向对方投递异步回执失败或未确认。",
                            "next_step": receipt_next_step,
                        },
                        system_guidence=[
                            build_tool_guidance(
                                kind="action_guidance",
                                reason="协同状态已成功提交台账，仅对方异步回执投递未确认。",
                                required_action="严禁再次调用 resolve_relay 重复闭环；请直接据实告知主人状态已生效但回执待确认。",
                            )
                        ],
                    )
                )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "relay_id": relay.relay_id,
                        "correlation_id": relay.correlation_id,
                        "status": relay.status,
                        "cited_note_ids": list(relay.cited_note_ids),
                        "cited_artifact_ids": list(relay.cited_artifact_ids),
                        "cited_artifacts": cited_artifacts,
                        "owner_notified_at": (
                            relay.owner_notified_at.isoformat() if relay.owner_notified_at else None
                        ),
                        "committed": True,
                        "delivered": res.delivered,
                        "owner_notice_delivered": res.owner_notice_delivered,
                        "no_change": res.no_change,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    args_model = (
        RestrictedResolveRelayArguments
        if restricted_relay_id is not None
        else ResolveRelayArguments
    )
    retry_text = (
        _RESOLVE_RELAY_RESTRICTED_RETRY_GUIDANCE
        if restricted_relay_id is not None
        else _RESOLVE_RELAY_MAIN_RETRY_GUIDANCE
    )
    return RegisteredTool(
        name="resolve_relay",
        description=tool_description_from_model(args_model),
        arguments_model=args_model,
        handler=keep_workspace,
        executor=exec_resolve_relay,
        return_types=("ordinary",),
        progress=ToolProgress(type="a2a", message="正在完成脉络回传"),
        retry_guidance=retry_text,
        hooks=(FeedbackOnlyHook(_render_resolve_relay_feedback),),
    )


def _unconfigured_finder_runtime() -> Any:
    raise ServiceUnavailableError("llm_not_configured", "主对话模型尚未配置，暂无法执行员工检索子助手。")


def build_group2_tools(
    *,
    owner_employee_id: str,
    relay_service: RelayService,
    max_hops: int,
    employee_finder_runner: EmployeeFinderRunner | None = None,
    employee_repo: EmployeeRepository | None = None,
    relay_repo: RelayRepository | None = None,
    runtime_getter: Callable[[], Any] | None = None,
) -> tuple[RegisteredTool, ...]:
    """构建组二 5 个协同工具（主会话视图下 restricted_relay_id=None，禁用 reply_direct）。"""
    if employee_finder_runner is not None:
        runner = employee_finder_runner
    else:
        eff_emp_repo = employee_repo if employee_repo is not None else getattr(relay_service, "_employee_repo", None)
        eff_relay_repo = relay_repo if relay_repo is not None else getattr(relay_service, "_relay_repo", None)
        eff_runtime_getter = runtime_getter if runtime_getter is not None else _unconfigured_finder_runtime
        runner = EmployeeFinderRunner(
            backend=MySQLEmployeeSearchBackend(eff_emp_repo, eff_relay_repo),  # type: ignore[arg-type]
            runtime_getter=eff_runtime_getter,
        )

    find_tool, view_candidates_tool = build_foreground_colleague_search_tools(
        owner_employee_id=owner_employee_id,
        runner=runner,
    )

    async def exec_send_message(arguments: SendWispMessageArguments) -> ToolExecution:
        try:
            record, delivered = await relay_service.send_outbound_relay(
                owner_employee_id,
                to_employee_id=arguments.to_employee_id,
                intent=arguments.intent,
                summary=arguments.summary,
                expected_items=arguments.expected_items,
                no_reply_needed=arguments.no_reply_needed,
                correlation_id=arguments.correlation_id,
                parent_relay_id=arguments.parent_relay_id,
                cited_artifact_ids=arguments.cited_artifact_ids,
            )
            cited_artifacts = await _resolve_cited_artifact_summaries(relay_service, record.cited_artifact_ids)
            if not delivered:
                send_next_step = "请勿重复调用 send_wisp_message 盲目重放，可先通过 list_pending_relay 核对状态并告知主人。"
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="failed",
                        failure_mode="failed",
                        tool_result={
                            "code": "relay_delivery_failed",
                            "relay_id": record.relay_id,
                            "correlation_id": record.correlation_id,
                            "status": record.status,
                            "hop_count": record.hop_count,
                            "max_hops": max_hops,
                            "cited_artifact_ids": list(record.cited_artifact_ids),
                            "cited_artifacts": cited_artifacts,
                            "committed": True,
                            "delivered": False,
                            "reason": "协同记录已写入台账，但投递至对方 Wisp 失败或尚未确认送达。",
                            "next_step": send_next_step,
                        },
                        system_guidence=[
                            build_tool_guidance(
                                kind="action_guidance",
                                reason="协同记录已写入台账，仅向对方异步投递暂未确认。",
                                required_action="严禁再次调用 send_wisp_message 重放同一消息；请先通过 list_pending_relay 核对状态并告知主人。",
                            )
                        ],
                    )
                )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "relay_id": record.relay_id,
                        "correlation_id": record.correlation_id,
                        "status": record.status,
                        "hop_count": record.hop_count,
                        "max_hops": max_hops,
                        "cited_artifact_ids": list(record.cited_artifact_ids),
                        "cited_artifacts": cited_artifacts,
                        "committed": True,
                        "delivered": True,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_list_relays(arguments: ListPendingRelayArguments) -> ToolExecution:
        try:
            items = await relay_service.list_relays(
                owner_employee_id,
                status_filter=arguments.status_filter,
                direction=arguments.direction,
                limit=arguments.limit,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "scope_description": (
                            f"状态={arguments.status_filter}" if arguments.status_filter else "默认未关闭记录"
                        ),
                        "total_matched": len(items),
                        "items": [
                            {
                                "relay_id": it.relay.relay_id,
                                "correlation_id": it.relay.correlation_id,
                                "counterpart_name": it.counterpart_name,
                                "intent": it.relay.intent,
                                "status": it.relay.status,
                                "summary": it.relay.summary,
                                "no_reply_needed": it.relay.no_reply_needed,
                                "updated_at": it.relay.updated_at.isoformat(),
                            }
                            for it in items
                        ],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return (
        find_tool,
        view_candidates_tool,
        RegisteredTool(
            name="send_wisp_message",
            description=tool_description_from_model(SendWispMessageArguments),
            arguments_model=SendWispMessageArguments,
            handler=keep_workspace,
            executor=exec_send_message,
            return_types=("ordinary",),
            progress=ToolProgress(type="a2a", message="正在与相关节点神经同步"),
            retry_guidance=_SEND_WISP_RETRY_GUIDANCE,
            hooks=(FeedbackOnlyHook(_render_send_relay_feedback),),
        ),
        RegisteredTool(
            name="list_pending_relay",
            description=tool_description_from_model(ListPendingRelayArguments),
            arguments_model=ListPendingRelayArguments,
            handler=keep_workspace,
            executor=exec_list_relays,
            return_types=("ordinary",),
            progress=ToolProgress(type="a2a", message="正在感应待回应脉络"),
            hooks=(FeedbackOnlyHook(_render_list_relay_feedback),),
        ),
        build_resolve_relay_tool(
            owner_employee_id=owner_employee_id,
            relay_service=relay_service,
            restricted_relay_id=None,
        ),
    )
