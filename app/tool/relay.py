"""组二 · Wisp-to-Wisp 协同传话之脚（4 个业务工具）：find_colleague_wisp、send_wisp_message、list_pending_relay、resolve_relay。"""

from __future__ import annotations

from typing import Annotated, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from pydantic import BaseModel, ConfigDict, Field

from app.service.relay import RelayAction, RelayService

from .common import error_execution, keep_workspace, render_error_feedback, sanitize_inline, with_feedback

RelayStatusFilter = Literal[
    "pending_owner_review",
    "waiting_reply",
    "answered_direct",
    "answered_confirmed",
    "closed",
]


class FindColleagueWispArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str = Field(
        min_length=1,
        max_length=100,
        description="同事查找关键词，支持姓名、别名、部门或岗位。",
    )
    department: str | None = Field(
        default=None,
        max_length=100,
        description="可选部门精确过滤条件，用于缩小重名候选范围。",
    )


class SendWispMessageArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    to_employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="经主人确认的目标在职同事 employee_id（来自 find_colleague_wisp）。",
    )
    intent: Literal["ask", "notify", "handoff"] = Field(
        description="主动出站意图：仅允许 ask（问询）、notify（单向通知）或 handoff（交接）；回复与关闭必须使用 resolve_relay。",
    )
    summary: str = Field(
        min_length=1,
        max_length=2000,
        description="面向对方同事 Wisp 的脱敏诉求摘要，严禁夹带主人私密笔记或隔离原件内容。",
    )
    expected_items: list[Annotated[str, Field(description="期望对方回应的单个要点条目。")]] = Field(
        default_factory=list,
        max_length=20,
        description="可选期望对方回应的要点清单。",
    )
    correlation_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="仅续聊时填写的关联链路 correlation_id，须与 parent_relay_id 成对出现。",
    )
    parent_relay_id: str | None = Field(
        default=None,
        min_length=36,
        max_length=36,
        description="仅续聊时填写的父协同记录 relay_id。",
    )
    no_reply_needed: bool | None = Field(
        default=None,
        description="是否无需回复：intent='notify' 必须为 true；ask/handoff 必须为 false。",
    )


class ListPendingRelayArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status_filter: RelayStatusFilter | None = Field(
        default=None,
        description="可选状态精确筛选（支持 pending_owner_review / waiting_reply / answered_direct / answered_confirmed / closed）；留空默认仅返回未关闭记录。",
    )
    direction: Literal["inbound", "outbound", "all"] = Field(
        default="all",
        description="协同方向筛选：inbound（收到）、outbound（发出）或 all（全部）。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="单次最多返回的记录条数。",
    )


class ResolveRelayArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")

    relay_id: str = Field(
        min_length=36,
        max_length=36,
        description="待处理的协同记录 relay_id（UUID）。",
    )
    action: RelayAction = Field(
        description="闭环动作：reply_direct（仅受限评估视图可用）、request_owner_review（转交主人确认）、reply_after_confirm（主人确认后回复）或 close（关闭）。",
    )
    reply_summary: str | None = Field(
        default=None,
        max_length=2000,
        description="回复类动作必填的脱敏答复摘要，不得夹带未授权私密信息。",
    )
    cited_note_ids: list[Annotated[str, Field(description="引用依据的单条本人工作笔记 UUID。")]] = Field(
        default_factory=list,
        max_length=50,
        description="引用依据的本人工作笔记 UUID 列表；action='reply_direct' 时强制非空且必须全部为未撤回 shareable 笔记。",
    )
    owner_note: str | None = Field(
        default=None,
        max_length=500,
        description="可选留给主人的简短透明说明。",
    )


def _render_find_colleague_feedback(
    _arguments: FindColleagueWispArguments,
    execution: ToolExecution,
    _context: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查找同事 Wisp", execution)
    payload = execution.result.tool_result
    candidates = payload.get("candidates") or []
    if not candidates:
        return with_feedback(
            execution,
            "### 查找同事结果\n- 查询已完成，未找到匹配的在职同事；请尝试调整姓名、别名或部门关键词。",
        )
    lines = [f"### 找到 {len(candidates)} 位在职候选同事"]
    if payload.get("is_ambiguous"):
        lines.append("- 提示：存在多个候选结果，请先向主人确认具体接收人后再发起协同。")
    for idx, item in enumerate(candidates, 1):
        if not isinstance(item, dict):
            continue
        lines.append(
            f"{idx}. {sanitize_inline(str(item.get('display_name') or ''))} "
            f"| 部门：{sanitize_inline(str(item.get('department') or ''))} "
            f"| 岗位：{sanitize_inline(str(item.get('title') or ''))} "
            f"| 匹配：{item.get('match_reason')} | ID：`{item.get('employee_id')}`"
        )
    return with_feedback(execution, "\n".join(lines))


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
        f"- 状态：{payload.get('status')} | 跳数：{payload.get('hop_count')} / {payload.get('max_hops')}",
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
        f"- 最新状态：{status}{extra}",
    )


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
                expected_version=None,
                restricted_relay_id=restricted_relay_id,
            )
            relay = res.relay
            if (
                not res.no_change
                and arguments.action in {"reply_direct", "reply_after_confirm", "close"}
                and not res.delivered
            ):
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="failed",
                        failure_mode="failed",
                        tool_result={
                            "code": "relay_receipt_delivery_failed",
                            "relay_id": relay.relay_id,
                            "correlation_id": relay.correlation_id,
                            "status": relay.status,
                            "committed": True,
                            "delivered": False,
                            "owner_notice_delivered": res.owner_notice_delivered,
                            "reason": "协同状态已提交台账，但向对方投递异步回执失败或未确认。",
                            "next_step": "台账状态已生效，请勿盲目重复闭环，请告知主人核对。",
                        },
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

    return RegisteredTool(
        name="resolve_relay",
        description=(
            "推进或闭环归属本人的协同记录（回复与关闭的唯一入口）。"
            "注意：reply_direct 仅限受限评估视图且必须引用非空 shareable 未撤回笔记；主会话仅在主人明确确认后使用 reply_after_confirm 或 close。"
        ),
        arguments_model=ResolveRelayArguments,
        handler=keep_workspace,
        executor=exec_resolve_relay,
        return_types=("ordinary",),
        hooks=(FeedbackOnlyHook(_render_resolve_relay_feedback),),
    )


def build_group2_tools(
    *,
    owner_employee_id: str,
    relay_service: RelayService,
    max_hops: int,
) -> tuple[RegisteredTool, ...]:
    """构建组二 4 个协同工具（主会话视图下 restricted_relay_id=None，禁用 reply_direct）。"""

    async def exec_find_colleague(arguments: FindColleagueWispArguments) -> ToolExecution:
        try:
            candidates, is_ambiguous = await relay_service.find_colleagues(
                owner_employee_id,
                query=arguments.query,
                department=arguments.department,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "candidates": [
                            {
                                "employee_id": c.employee_id,
                                "display_name": c.display_name,
                                "department": c.department,
                                "title": c.title,
                                "status": c.status,
                                "match_reason": c.match_reason,
                            }
                            for c in candidates
                        ],
                        "is_ambiguous": is_ambiguous,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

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
            )
            if not delivered:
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
                            "committed": True,
                            "delivered": False,
                            "reason": "协同记录已写入台账，但投递至对方 Wisp 失败或尚未确认送达。",
                            "next_step": "请勿重复调用 send_wisp_message 盲目重放，可先通过 list_pending_relay 核对状态并告知主人。",
                        },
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
        RegisteredTool(
            name="find_colleague_wisp",
            description="在单公司在职员工花名册中按姓名、别名、部门或岗位查找同事 Wisp；存在多个候选时须先向主人确认。",
            arguments_model=FindColleagueWispArguments,
            handler=keep_workspace,
            executor=exec_find_colleague,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_find_colleague_feedback),),
        ),
        RegisteredTool(
            name="send_wisp_message",
            description="向已确认的同事 Wisp 发起脱敏主动协同（仅 ask、notify 或 handoff）；严禁用于回复或关闭已有协同。",
            arguments_model=SendWispMessageArguments,
            handler=keep_workspace,
            executor=exec_send_message,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_send_relay_feedback),),
        ),
        RegisteredTool(
            name="list_pending_relay",
            description="查询归属本人的协同记录；不传 status_filter 时默认仅返回未关闭记录，显式传入 closed 可查看已关闭记录。",
            arguments_model=ListPendingRelayArguments,
            handler=keep_workspace,
            executor=exec_list_relays,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_list_relay_feedback),),
        ),
        build_resolve_relay_tool(
            owner_employee_id=owner_employee_id,
            relay_service=relay_service,
            restricted_relay_id=None,
        ),
    )
