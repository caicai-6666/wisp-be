"""向后追溯子 Agent 专属工具组（服务端有界 BFS：真实跳数、并行加锁、20 节点/6 跳硬上限与提交必经探查）。"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Annotated, Any, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.json_codec import load_model_json, validate_model_payload
from pydantic import BaseModel, ConfigDict, Field

from app.model import (
    EventEdgeInput,
    EventEdgeRecord,
    EventEdgeType,
    EventItemRole,
    RelayRecord,
    VALID_EVENT_ITEM_ROLES,
    WorkNoteRecord,
    ensure_utc_datetime,
    ensure_uuid_v4,
    validate_and_resolve_event_dag,
)
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.event import EventService
from app.service.work_note import WorkNoteService
from app.tool.common import (
    compact_nested_json_schema,
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    redact_internal_ids,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

TracerHeartbeat = Callable[[str], None]
HARD_MAX_TRACE_NODES = 20
HARD_MAX_TRACE_DEPTH = 6
_REDACTED_ID_LABEL = "[已脱敏编号]"
_REDACTED_SNIPPET_LABEL = "[已脱敏受限原件片段]"
_REDACTED_LEAK_BLOCK_LABEL = "[已脱敏：包含隐藏或敏感原件片段]"
_REDACTED_UNVERIFIABLE_LABEL = "[已脱敏：存在无法核验的受限原件]"
_INTERNAL_PREFIX_ID_RE = re.compile(r"aep_[A-Za-z0-9_-]{4,}|(?:tree|sub)-[A-Za-z0-9_-]+")


def _redact_sealed_ids_only(raw_path: str, *, sealed_ids: Sequence[str]) -> str:
    if not raw_path or not sealed_ids:
        return raw_path
    result = raw_path
    candidates: set[str] = set()
    for sid in sealed_ids:
        if not sid or not sid.strip():
            continue
        cleaned = sid.strip()
        candidates.add(cleaned)
        if len(cleaned) == 36 and "-" in cleaned:
            candidates.add(cleaned.replace("-", ""))
    for candidate in sorted(candidates, key=len, reverse=True):
        result = re.sub(re.escape(candidate), _REDACTED_ID_LABEL, result, flags=re.IGNORECASE)
    return result


def _redact_peek_field(
    raw: str,
    *,
    sealed_ids: Sequence[str],
    guards: Sequence[Any],
    preserve_newlines: bool,
) -> str:
    if not raw:
        return ""
    step1 = redact_internal_ids(raw, secret_ids=sealed_ids, preserve_newlines=preserve_newlines)
    step1 = _INTERNAL_PREFIX_ID_RE.sub(_REDACTED_ID_LABEL, step1)
    if not step1 or not guards:
        return step1
    lines = step1.split("\n") if preserve_newlines else [step1]
    sanitized_lines: list[str] = []
    for line in lines:
        if line:
            try:
                hit = any(g.find_leak([line]) for g in guards)
            except ValueError:
                return _REDACTED_UNVERIFIABLE_LABEL
            if hit:
                sanitized_lines.append(_REDACTED_SNIPPET_LABEL)
                continue
        sanitized_lines.append(line)
    recombined = "\n".join(sanitized_lines)
    if recombined:
        try:
            cross_hit = any(g.find_leak([recombined]) for g in guards)
        except ValueError:
            return _REDACTED_UNVERIFIABLE_LABEL
        if cross_hit:
            return _REDACTED_LEAK_BLOCK_LABEL
    return recombined


@dataclass
class TraceDecision:
    """向后追溯子 Agent 收口结果（全部 ID 已通过服务端有界 BFS 与 S_frozen 双重校验）。"""

    matched_relay_ids: list[str] = field(default_factory=list)
    roles: dict[str, EventItemRole] = field(default_factory=dict)
    title: str = ""
    summary: str = ""
    merge_target_event_id: str | None = None
    needs_stage2: bool = False
    stage2_focus_questions: list[str] = field(default_factory=list)
    explored_relay_ids: set[str] = field(default_factory=set)
    discovered_frozen_relay_ids: set[str] = field(default_factory=set)
    employee_depth: dict[str, int] = field(default_factory=dict)
    edges: list[EventEdgeInput] = field(default_factory=list)
    edge_attachments_explicit: bool = False
    submitted: bool = False


class InspectEmployeeWindowArguments(BaseModel):
    """当你需要沿已发现参与员工继续查看同一事项的上下游交互时，使用这个工具。返回冻结边界内交互列表、跳数与已探查数；可继续追相邻人、调 peek_employee_work_notes 辅助查笔记线索或调 search_existing_events 判合并，齐全后调 submit_trace_result。禁跳跃探查无关人，超限立即收口。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="待探查员工 ID，取自初始参与人或先前窗口返回。",
    )
    since_iso: str | None = Field(
        default=None,
        max_length=64,
        description="可选起始时间（UTC ISO-8601，如\"2026-12-27T08:00:00Z\"）；省略或 null 时沿用本轮任务默认追溯起点。",
    )
    until_iso: str | None = Field(
        default=None,
        max_length=64,
        description="可选结束时间（UTC ISO-8601）；省略或 null 时沿用默认向后观测终点且不超过冻结时间边界。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=20,
        description="最多返回条数（1~20，默认 20），受剩余配额约束。",
    )


class PeekEmployeeWorkNotesArguments(BaseModel):
    """当你需要只读查看员工同期工作笔记以辅助判断跨词断点因果时，使用这个工具。返回未撤回笔记编号、路径、标题、摘要、类别、可见性、时间与内容摘录；核对关联后继续调 inspect_employee_window 或调 submit_trace_result 提交。仅作关联线索，严禁将私人原文抄入事件摘要，不越冻结边界，空结果不代表无参与。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="目标员工 ID，取自任务说明或交互窗口。",
    )
    query: str | None = Field(
        default=None,
        max_length=120,
        description="可选关键词，如\"预算\"；省略或 null 不过滤。",
    )
    since_iso: str | None = Field(
        default=None,
        max_length=64,
        description="可选起始时间（UTC ISO-8601）；省略或 null 时默认取本轮追溯起点前 24 小时。",
    )
    until_iso: str | None = Field(
        default=None,
        max_length=64,
        description="可选结束时间（UTC ISO-8601）；省略或 null 时沿用默认向后观测终点且不超过冻结时间边界。",
    )
    limit: int = Field(
        default=10,
        ge=1,
        le=30,
        description="最大条数（1~30，默认 10）。",
    )


class SearchExistingEventsArguments(BaseModel):
    """当你需要排查当前事项是否已有未结案事件以便提请合并时，使用这个工具。返回活跃事件的 event_id、状态、标题与根员工列表；确认为同一事项时可将 event_id 填入 submit_trace_result.merge_target_event_id，否则继续探查或直接提交新事件。不含已归档事件，空结果勿臆造。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    query: str = Field(
        default="",
        max_length=120,
        description="匹配标题或摘要的关键词；省略或传空字符串 \"\" 返回最近活跃事件（不支持 null）。",
    )
    limit: int = Field(
        default=10,
        ge=1,
        le=30,
        description="最大条数（1~30，默认 10）。",
    )


class RelayRoleAssignment(BaseModel):
    """单条交互在事件链中的角色映射。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    relay_id: str = Field(
        min_length=36,
        max_length=36,
        description="归入本事件的交互 36 位 UUID v4，取自 matched_relay_ids。",
    )
    role_in_event: Literal["root_seed", "intermediate", "leaf", "branch", "merge_join", "followup"] = Field(
        description="角色：root_seed 起点、intermediate 中转、leaf 末端、branch 分叉、merge_join 汇合、followup 续接跟进。",
    )


class RelayEdgeAttachment(BaseModel):
    """单条新增交互挂接到上游父节点的显式因果边声明。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    child_relay_id: str = Field(
        min_length=36,
        max_length=36,
        description="下游子交互 36 位 UUID v4，取自 matched_relay_ids 或当前事件节点。",
    )
    parent_relay_ids: list[
        Annotated[
            str,
            Field(description="上游父交互 36 位 UUID v4，取自当前分支骨架或 matched_relay_ids。"),
        ]
    ] = Field(
        min_length=1,
        max_length=10,
        description="上游父交互 UUID 列表（1~10 条；merge_join 汇合须至少 2 条父边）。",
    )
    edge_type: EventEdgeType = Field(
        default="continue",
        description="边类型：continue 续接、branch 分叉、reply_back 精确反向回传、merge_join 多父汇合、indirect_handoff 跨人口头转交（须附 evidence_note_id）。",
    )
    evidence_note_id: str | None = Field(
        default=None,
        max_length=36,
        description="仅 indirect_handoff 必填的真实未撤回工作笔记 36 位 UUID v4（取自 peek_employee_work_notes）；其他边类型省略或 null。",
    )
    reason: str = Field(
        default="",
        max_length=200,
        description="可选简短脱敏因果说明（≤200 字符）；禁抄笔记或敏感原件原文，无说明传空字符串 \"\"（不支持 null）。",
    )


class SubmitTraceResultArguments(BaseModel):
    """当你需要提交交互链探查结果（命中记录、显式因果边贴点、脱敏标题摘要、合并目标与后续求证需求）时，使用这个工具。返回命中数与边数；成功后直接调 finish_task。收尾无尾项传空列表；新建且不合并时必填 title，若被拒按提示修正重贴，禁传未探查 ID 或敏感原文。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    matched_relay_ids: list[
        Annotated[
            str,
            Field(description="已通过窗口探查发现的 36 位交互 UUID v4。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=20,
        description="归属本事件的交互 UUID 列表（≤20 条）；无新增传 []。",
    )
    edge_attachments: list[
        Annotated[
            RelayEdgeAttachment,
            Field(description="单条子交互到上游父交互集合的因果挂接声明。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=20,
        description="可选显式因果边贴点列表（≤20 条）；分支、回传、合流与跨人口头转交建议显式指定，省略或 [] 时自动推导兼容边。",
    )
    role_assignments: list[
        Annotated[
            RelayRoleAssignment,
            Field(description="单条交互的角色指派对象（relay_id 与 role_in_event）。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=20,
        description="可选角色指派（≤20 条）；省略或 [] 时按任务模式默认分配（新建按顺序分 root_seed/intermediate/leaf，收尾默认 leaf，延长默认 followup，新链合并默认 merge_join）。",
    )
    title: str = Field(
        default="",
        max_length=200,
        description="脱敏事件标题，如\"采购窗口对齐\"；新建且不合并时必填，合并或收尾无新增时省略或传空字符串 \"\"（不支持 null）。",
    )
    summary: str = Field(
        default="",
        max_length=1000,
        description="脱敏事件摘要；禁抄敏感原件或笔记原文，省略或传空字符串 \"\" 时沿用既有或默认摘要（不支持 null）。",
    )
    merge_target_event_id: str | None = Field(
        default=None,
        max_length=36,
        description="可选合并目标活跃事件 36 位 UUID v4；不合并省略或 null。",
    )
    needs_stage2: bool = Field(
        default=False,
        description="是否需要进一步深入现场求证（如多跳分叉、阻塞或关键原件）；默认 false。",
    )
    stage2_focus_questions: list[
        Annotated[
            str,
            Field(description="单条聚焦核实问题短句。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=10,
        description="可选聚焦核实问题列表（≤10 条）；无需深入求证时省略或 []。",
    )


def _parse_iso_utc(raw: str | None, *, fallback: datetime) -> datetime:
    if raw is None or not raw.strip():
        return fallback
    parsed = datetime.fromisoformat(raw.strip())
    utc_dt = ensure_utc_datetime(parsed)
    assert utc_dt is not None
    return utc_dt


def _render_window_feedback(
    _args: InspectEmployeeWindowArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("探查员工交互窗口", execution)
    data = execution.result.tool_result
    items = data.get("items") or []
    header = (
        f"### 员工 {sanitize_inline(str(data.get('employee_id') or ''))} 交互窗口"
        f"（服务端跳数 {data.get('hop_depth')}/{data.get('max_trace_depth')}，"
        f"已探查 {data.get('explored_count')}/{data.get('max_trace_nodes')}，命中 {len(items)} 条）"
    )
    if not items:
        return with_feedback(execution, f"{header}\n当前冻结边界与时间窗内无匹配交互。")
    lines = [header]
    for it in items:
        claimed_tag = ""
        if it.get("claimed_event_ids"):
            first_eid = str(it["claimed_event_ids"][0])
            claimed_tag = f" [已归属 E-{first_eid[:8]} ({first_eid})]"
        reply = f" | 答复：{sanitize_inline(str(it['reply_summary']))}" if it.get("reply_summary") else ""
        lines.append(
            f"- {it['relay_id']} | corr={it['correlation_id']} | {it['direction']} {it['intent']} "
            f"| {it['from_employee_id']}→{it['to_employee_id']} | {it['status']}{claimed_tag}\n"
            f"  摘要：{sanitize_inline(str(it.get('summary') or ''))}{reply}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_peek_notes_feedback(
    _args: PeekEmployeeWorkNotesArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("轻瞟同期工作笔记", execution)
    notes = execution.result.tool_result.get("notes") or []
    if not notes:
        return with_feedback(execution, "指定时间窗内未查到匹配的工作笔记。")
    lines = [f"### 同期工作笔记线索（共 {len(notes)} 条，仅供辅助判断跨词关联）"]
    for note in notes:
        path_label = sanitize_inline(str(note.get("relative_path") or ""), max_len=120)
        title_label = sanitize_inline(str(note.get("title") or ""), max_len=80)
        desc_label = sanitize_inline(str(note.get("description") or ""), max_len=120)
        excerpt = sanitize_inline(str(note.get("content") or ""), max_len=160)
        lines.append(
            f"- {note['note_id']} | {path_label} | ({note['category']}) [{note['visibility']}] {note['created_at']}\n"
            f"  标题：{title_label} | 摘要：{desc_label}\n"
            f"  摘录：{excerpt}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_search_events_feedback(
    _args: SearchExistingEventsArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("检索已有活跃事件", execution)
    events = execution.result.tool_result.get("events") or []
    if not events:
        return with_feedback(execution, "未检索到匹配的活跃事件。")
    lines = [f"### 已有活跃事件（共 {len(events)} 条）"]
    for evt in events:
        lines.append(
            f"- E-{str(evt['event_id'])[:8]} ({evt['event_id']}) | 状态：{evt['status']} "
            f"| 标题：{sanitize_inline(str(evt['title']))} | 根：{','.join(evt.get('root_employee_ids') or [])}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_submit_trace_feedback(
    _args: SubmitTraceResultArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("提交追溯结果", execution)
    data = execution.result.tool_result
    merge_tip = f"，提请合并至 {data['merge_target_event_id']}" if data.get("merge_target_event_id") else ""
    edge_tip = f"，已校验因果边 {data.get('edge_count', 0)} 条" if data.get("edge_count") is not None else ""
    return with_feedback(
        execution,
        f"已记录追溯结果：命中 {data.get('matched_count')} 条冻结交互{edge_tip}{merge_tip}，"
        f"needs_stage2={data.get('needs_stage2')}。请调用 finish_task 收口。",
    )


def build_relay_tracer_tools(
    *,
    mode: Literal["new_event", "sweep", "extend"],
    cutoff_at: datetime,
    default_since: datetime,
    default_lookahead_hours: int,
    allowed_frozen_relay_ids: set[str] | frozenset[str],
    max_trace_nodes: int,
    max_trace_depth: int,
    relay_repo: RelayRepository,
    work_note_service: WorkNoteService,
    event_service: EventService,
    decision: TraceDecision,
    seed_relays: Sequence[RelayRecord] = (),
    seed_employee_ids: Sequence[str] = (),
    existing_relays: Sequence[RelayRecord] = (),
    existing_edges: Sequence[EventEdgeRecord] = (),
    current_event_id: str | None = None,
    artifact_service: ArtifactService | None = None,
    sealed_guard: Any | None = None,
    on_heartbeat: TracerHeartbeat | None = None,
) -> tuple[RegisteredTool, ...]:
    """构建向后追溯子 Agent 的 4 个受限工具（含显式 DAG 合理性校验与 R1 暂存态撤销）。"""
    effective_max_nodes = max(1, min(int(max_trace_nodes), HARD_MAX_TRACE_NODES))
    effective_max_depth = max(1, min(int(max_trace_depth), HARD_MAX_TRACE_DEPTH))
    allowed_set = frozenset(allowed_frozen_relay_ids)
    safe_cutoff = ensure_utc_datetime(cutoff_at)
    assert safe_cutoff is not None
    default_until = min(safe_cutoff, ensure_utc_datetime(default_since) + timedelta(hours=default_lookahead_hours))  # type: ignore[operator]
    bfs_lock = asyncio.Lock()
    peeked_notes_by_id: dict[str, WorkNoteRecord] = {}
    base_existing_relays: dict[str, RelayRecord] = {r.relay_id: r for r in existing_relays}
    for sr in seed_relays:
        base_existing_relays.setdefault(sr.relay_id, sr)
    existing_node_ids_initial = frozenset(r.relay_id for r in existing_relays)
    base_existing_edges: tuple[EventEdgeRecord, ...] = tuple(existing_edges)

    # 初始化服务端 BFS 状态：种子/旧链员工深度为 0；new_event 模式的硬链直接计入节点预算。
    for emp_id in seed_employee_ids:
        cleaned = emp_id.strip()
        if cleaned:
            decision.employee_depth[cleaned] = min(decision.employee_depth.get(cleaned, 0), 0)
    hard_chain_ids: set[str] = set()
    for relay in seed_relays:
        decision.employee_depth[relay.from_employee_id] = 0
        decision.employee_depth[relay.to_employee_id] = 0
        if mode == "new_event":
            hard_chain_ids.add(relay.relay_id)
            decision.explored_relay_ids.add(relay.relay_id)
            if relay.relay_id in allowed_set:
                decision.discovered_frozen_relay_ids.add(relay.relay_id)

    def _beat(stage: str) -> None:
        if on_heartbeat is not None:
            on_heartbeat(stage)

    async def exec_inspect_window(arguments: InspectEmployeeWindowArguments) -> ToolExecution:
        try:
            _beat("tracer:inspect_employee_window")
            emp_id = arguments.employee_id.strip()
            if not emp_id:
                raise ValueError("employee_id 不能为空。")
            async with bfs_lock:
                if emp_id not in decision.employee_depth:
                    raise ValueError(
                        f"员工 {emp_id} 不在当前 BFS 相邻边界内，禁止跳跃探查无关员工。"
                    )
                true_hop = decision.employee_depth[emp_id] + 1
                if true_hop > effective_max_depth:
                    raise ValueError(
                        f"服务端真实 BFS 跳数 {true_hop} 超出上限 {effective_max_depth}，请停止扩张并收口。"
                    )
                remaining_quota = effective_max_nodes - len(decision.explored_relay_ids)
                if remaining_quota <= 0:
                    raise ValueError(
                        f"已达服务端 BFS 节点上限 {effective_max_nodes}，请立即调用 submit_trace_result 收口。"
                    )
                since = _parse_iso_utc(arguments.since_iso, fallback=default_since)
                until = min(_parse_iso_utc(arguments.until_iso, fallback=default_until), safe_cutoff)
                eff_limit = min(int(arguments.limit), remaining_quota)
                rows = await relay_repo.list_employee_window_for_miner(
                    emp_id,
                    since,
                    until,
                    cutoff_at=safe_cutoff,
                    allowed_unclaimed_relay_ids=allowed_set,
                    limit=max(1, min(effective_max_nodes, 50)),
                )
                payload_items = []
                new_added = 0
                for item in rows:
                    r = item.relay
                    is_new = r.relay_id not in decision.explored_relay_ids
                    if is_new:
                        if len(decision.explored_relay_ids) >= effective_max_nodes or new_added >= eff_limit:
                            break
                        decision.explored_relay_ids.add(r.relay_id)
                        new_added += 1
                    if r.relay_id in allowed_set:
                        decision.discovered_frozen_relay_ids.add(r.relay_id)
                    for neighbor in (r.from_employee_id, r.to_employee_id):
                        prev_d = decision.employee_depth.get(neighbor)
                        if prev_d is None or true_hop < prev_d:
                            decision.employee_depth[neighbor] = true_hop
                    payload_items.append(
                        {
                            "relay_id": r.relay_id,
                            "correlation_id": r.correlation_id,
                            "parent_relay_id": r.parent_relay_id,
                            "from_employee_id": r.from_employee_id,
                            "to_employee_id": r.to_employee_id,
                            "direction": item.direction,
                            "intent": r.intent,
                            "status": r.status,
                            "summary": r.summary,
                            "reply_summary": r.reply_summary,
                            "claimed_event_ids": list(item.claimed_event_ids),
                            "created_at": r.created_at.isoformat(),
                        }
                    )
                explored_count = len(decision.explored_relay_ids)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "employee_id": emp_id,
                        "hop_depth": true_hop,
                        "max_trace_depth": effective_max_depth,
                        "explored_count": explored_count,
                        "max_trace_nodes": effective_max_nodes,
                        "items": payload_items,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_peek_notes(arguments: PeekEmployeeWorkNotesArguments) -> ToolExecution:
        try:
            _beat("tracer:peek_employee_work_notes")
            emp_id = arguments.employee_id.strip()
            since = _parse_iso_utc(arguments.since_iso, fallback=default_since - timedelta(hours=24))
            until = min(_parse_iso_utc(arguments.until_iso, fallback=default_until), safe_cutoff)
            notes = await work_note_service.list_notes_for_background(
                emp_id,
                query=arguments.query,
                since=since,
                until=until,
                include_withdrawn=False,
                include_content_excerpt=True,
                limit=arguments.limit,
            )
            for n in notes:
                peeked_notes_by_id[n.note_id] = n

            sealed_ids: tuple[str, ...] = ()
            note_text_guard: Any | None = None
            guard_failed = False
            if notes:
                effective_artifact_service = artifact_service or getattr(
                    work_note_service,
                    "_artifact_service",
                    None,
                )
                build_guard = (
                    getattr(effective_artifact_service, "build_work_note_sealed_guard", None)
                    if effective_artifact_service is not None
                    else None
                )
                if callable(build_guard):
                    try:
                        sealed_ids, note_text_guard = await build_guard(emp_id)
                    except Exception:
                        guard_failed = True

            guards = [g for g in (note_text_guard, sealed_guard) if g is not None]
            rendered_notes: list[dict[str, Any]] = []
            for n in notes:
                if guard_failed:
                    safe_path = n.relative_path
                    safe_title = _REDACTED_UNVERIFIABLE_LABEL
                    safe_desc = _REDACTED_UNVERIFIABLE_LABEL
                    safe_content = _REDACTED_UNVERIFIABLE_LABEL
                    safe_tags = [_REDACTED_UNVERIFIABLE_LABEL] if n.tags else []
                else:
                    safe_path = _redact_sealed_ids_only(n.relative_path, sealed_ids=sealed_ids)
                    safe_title = _redact_peek_field(
                        n.title,
                        sealed_ids=sealed_ids,
                        guards=guards,
                        preserve_newlines=False,
                    )
                    safe_desc = _redact_peek_field(
                        n.description,
                        sealed_ids=sealed_ids,
                        guards=guards,
                        preserve_newlines=False,
                    )
                    safe_content = _redact_peek_field(
                        n.content,
                        sealed_ids=sealed_ids,
                        guards=guards,
                        preserve_newlines=True,
                    )[:400]
                    safe_tags = [
                        _redact_peek_field(
                            tag,
                            sealed_ids=sealed_ids,
                            guards=guards,
                            preserve_newlines=False,
                        )
                        for tag in n.tags
                    ]
                rendered_notes.append(
                    {
                        "note_id": n.note_id,
                        "relative_path": safe_path,
                        "title": safe_title,
                        "description": safe_desc,
                        "category": n.category,
                        "visibility": n.visibility,
                        "content": safe_content,
                        "tags": safe_tags,
                        "created_at": n.created_at.isoformat(),
                    }
                )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={"notes": rendered_notes},
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_search_events(arguments: SearchExistingEventsArguments) -> ToolExecution:
        try:
            _beat("tracer:search_existing_events")
            events = await event_service.search_active_events(
                arguments.query,
                statuses=("open", "awaiting_closure"),
                limit=arguments.limit,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "events": [
                            {
                                "event_id": e.event_id,
                                "status": e.status,
                                "title": e.title,
                                "summary": e.summary[:240],
                                "root_employee_ids": list(e.root_employee_ids),
                                "leaf_employee_ids": list(e.leaf_employee_ids),
                            }
                            for e in events
                        ]
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    def _invalidate_trace_decision() -> None:
        # 仅清空暂存提交结果，保留已探查 BFS 集合与员工深度供当轮修正重贴。
        decision.matched_relay_ids = []
        decision.roles = {}
        decision.title = ""
        decision.summary = ""
        decision.merge_target_event_id = None
        decision.needs_stage2 = False
        decision.stage2_focus_questions = []
        decision.edges = []
        decision.edge_attachments_explicit = False
        decision.submitted = False

    def _parse_trace_arguments(raw: str) -> SubmitTraceResultArguments:
        _invalidate_trace_decision()
        return validate_model_payload(SubmitTraceResultArguments, load_model_json(raw))

    async def exec_submit_trace(arguments: SubmitTraceResultArguments) -> ToolExecution:
        _invalidate_trace_decision()
        try:
            _beat("tracer:submit_trace_result")
            async with bfs_lock:
                deduped_ids: list[str] = []
                seen: set[str] = set()
                for raw_rid in arguments.matched_relay_ids:
                    rid = ensure_uuid_v4(raw_rid.strip(), field_name="relay_id")
                    if rid not in allowed_set:
                        raise ValueError(f"交互记录 {rid} 不在当前剩余冻结集合 S_frozen 内，严禁越界认领。")
                    if rid not in decision.discovered_frozen_relay_ids:
                        raise ValueError(
                            f"交互记录 {rid} 未经过本轮服务端 BFS 探查发现，严禁绕过探查直接提交。"
                        )
                    if rid not in seen:
                        seen.add(rid)
                        deduped_ids.append(rid)

                total_combined = hard_chain_ids | seen
                if len(total_combined) > effective_max_nodes:
                    raise ValueError(
                        f"硬链与提交交互合计 {len(total_combined)} 条超出节点硬上限 {effective_max_nodes}。"
                    )

                roles: dict[str, EventItemRole] = {}
                for assign in arguments.role_assignments:
                    rid = ensure_uuid_v4(assign.relay_id.strip(), field_name="relay_id")
                    if rid not in seen:
                        continue
                    if assign.role_in_event not in VALID_EVENT_ITEM_ROLES:
                        raise ValueError(f"非法角色：{assign.role_in_event}")
                    roles[rid] = assign.role_in_event

                merge_target: str | None = None
                if arguments.merge_target_event_id and arguments.merge_target_event_id.strip():
                    if mode == "sweep":
                        raise ValueError(
                            "收尾追溯（sweep）仅用于补齐已确认办结事件的尾项，不支持填写 merge_target_event_id 合并事件；请移除 merge_target_event_id 后重新提交。"
                        )
                    merge_target = ensure_uuid_v4(
                        arguments.merge_target_event_id.strip(),
                        field_name="merge_target_event_id",
                    )
                    if current_event_id is not None and merge_target == current_event_id:
                        raise ValueError("merge_target_event_id 不能指向当前事件自身。")
                    target_event = await event_service.get_event(merge_target)
                    if target_event is None or target_event.status not in {"open", "awaiting_closure"}:
                        raise ValueError("merge_target_event_id 必须指向存在的 open 或 awaiting_closure 事件。")

                if mode in {"extend", "sweep"} and not deduped_ids and not merge_target and arguments.edge_attachments:
                    raise ValueError(
                        "extend/sweep 未新增任何 matched_relay_ids 且未指定合并目标时，不能单独提交 edge_attachments；"
                        "无新增请同时传 matched_relay_ids=[] 与 edge_attachments=[]，或补充新增交互后再提交。"
                    )

                if mode == "new_event" and not merge_target and not arguments.title.strip():
                    raise ValueError("新建事件时 title 不能为空。")

                proposed_edges: list[EventEdgeInput] = []
                evidence_note_ids: list[str] = []
                for att in arguments.edge_attachments:
                    child_id = ensure_uuid_v4(att.child_relay_id.strip(), field_name="child_relay_id")
                    ev_nid: str | None = None
                    if att.evidence_note_id is not None and att.evidence_note_id.strip():
                        ev_nid = ensure_uuid_v4(att.evidence_note_id.strip(), field_name="evidence_note_id")
                        if ev_nid not in evidence_note_ids:
                            evidence_note_ids.append(ev_nid)
                    link_basis = "work_note_backed" if att.edge_type == "indirect_handoff" else "llm_inferred"
                    cleaned_pids: list[str] = []
                    for raw_pid in att.parent_relay_ids:
                        cleaned_pids.append(ensure_uuid_v4(raw_pid.strip(), field_name="parent_relay_id"))
                    if len(set(cleaned_pids)) != len(cleaned_pids):
                        raise ValueError("单条 edge_attachments 的 parent_relay_ids 不能包含重复父节点。")
                    for parent_id in cleaned_pids:
                        proposed_edges.append(
                            EventEdgeInput(
                                parent_relay_id=parent_id,
                                child_relay_id=child_id,
                                edge_type=att.edge_type,
                                link_basis=link_basis,  # type: ignore[arg-type]
                                evidence_note_id=ev_nid,
                                reason=att.reason.strip(),
                            )
                        )

                edge_count = 0
                should_validate_dag = (
                    bool(proposed_edges)
                    or bool(merge_target)
                    or (mode == "new_event" and bool(total_combined))
                    or (mode in {"extend", "sweep"} and bool(deduped_ids))
                )
                if should_validate_dag:
                    if merge_target:
                        tgt_items = await event_service.list_event_items(merge_target)
                        tgt_edges = await event_service.list_event_edges(merge_target)
                        tgt_ids = {it.relay_id for it in tgt_items}
                        if mode == "new_event":
                            needed_ids = list(dict.fromkeys([*tgt_ids, *total_combined]))
                            dag_existing_edges: tuple[EventEdgeRecord, ...] = tuple(tgt_edges)
                        else:
                            needed_ids = list(
                                dict.fromkeys([*tgt_ids, *existing_node_ids_initial, *deduped_ids])
                            )
                            dag_existing_edges = (*tgt_edges, *base_existing_edges)
                        dag_existing_ids: frozenset[str] = frozenset()
                    else:
                        needed_ids = list(
                            dict.fromkeys(
                                [
                                    *(existing_node_ids_initial if mode in {"extend", "sweep"} else ()),
                                    *(total_combined if mode == "new_event" else deduped_ids),
                                ]
                            )
                        )
                        dag_existing_ids = existing_node_ids_initial if mode in {"extend", "sweep"} else frozenset()
                        dag_existing_edges = base_existing_edges if mode in {"extend", "sweep"} else ()

                    dag_relays = {
                        rid: base_existing_relays[rid]
                        for rid in needed_ids
                        if rid in base_existing_relays
                    }
                    missing_relays = [rid for rid in needed_ids if rid not in dag_relays]
                    if missing_relays:
                        for rec in await relay_repo.list_by_ids_for_miner(missing_relays):
                            dag_relays[rec.relay_id] = rec

                    all_note_ids = list(
                        dict.fromkeys(
                            [
                                *(e.evidence_note_id for e in dag_existing_edges if e.evidence_note_id),
                                *evidence_note_ids,
                            ]
                        )
                    )
                    notes_map: dict[str, WorkNoteRecord] = {}
                    if all_note_ids:
                        notes_map = await work_note_service.get_notes_by_ids_for_background(all_note_ids)

                    effective_sealed_guard: Any | None = None
                    if any(e.reason for e in proposed_edges):
                        if sealed_guard is not None:
                            effective_sealed_guard = sealed_guard
                        elif artifact_service is not None:
                            emp_ids = sorted(
                                {
                                    emp
                                    for r in dag_relays.values()
                                    for emp in (r.from_employee_id, r.to_employee_id)
                                }
                            )
                            if emp_ids:
                                effective_sealed_guard = (
                                    await artifact_service.build_sealed_text_guard_for_employees(emp_ids)
                                )

                    resolved = validate_and_resolve_event_dag(
                        relays_map=dag_relays,
                        existing_relay_ids=dag_existing_ids,
                        existing_edges=dag_existing_edges,
                        proposed_edges=proposed_edges if arguments.edge_attachments else None,
                        evidence_notes_map=notes_map,
                        cutoff_at=safe_cutoff,
                        allow_legacy_backfill=(not arguments.edge_attachments),
                        require_connected=True,
                        peeked_notes=peeked_notes_by_id,
                        sealed_guard=effective_sealed_guard,
                    )
                    edge_count = len(resolved.edges)

                decision.matched_relay_ids = deduped_ids
                decision.roles = roles
                decision.title = arguments.title.strip()[:200]
                decision.summary = arguments.summary.strip()[:1000]
                decision.merge_target_event_id = merge_target
                decision.needs_stage2 = bool(arguments.needs_stage2)
                decision.stage2_focus_questions = [q.strip()[:200] for q in arguments.stage2_focus_questions if q.strip()]
                # 仅暂存本轮显式声明并通过校验的边，避免持久化复校时把已有边误判为冲突重申。
                decision.edges = proposed_edges
                decision.edge_attachments_explicit = bool(arguments.edge_attachments)
                decision.submitted = True

            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "mode": mode,
                        "matched_count": len(deduped_ids),
                        "edge_count": edge_count,
                        "merge_target_event_id": merge_target,
                        "needs_stage2": decision.needs_stage2,
                    },
                )
            )
        except Exception as exc:
            _invalidate_trace_decision()
            return error_execution(
                exc,
                required_action=(
                    "先前暂存的追溯结果已自动撤销。请核对所有 ID 均已在冻结窗口内探查、"
                    "单根有向连通无环且无时间倒挂、indirect_handoff 附真实未撤回 evidence_note_id、"
                    "且 title/summary/reason 均不含敏感或私人笔记原文（非空 str 传 \"\" 勿传 null），修正后重新提交。"
                ),
            )

    return (
        RegisteredTool(
            name="inspect_employee_window",
            description=tool_description_from_model(InspectEmployeeWindowArguments),
            arguments_model=InspectEmployeeWindowArguments,
            handler=keep_workspace,
            executor=exec_inspect_window,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_window_feedback),),
        ),
        RegisteredTool(
            name="peek_employee_work_notes",
            description=tool_description_from_model(PeekEmployeeWorkNotesArguments),
            arguments_model=PeekEmployeeWorkNotesArguments,
            handler=keep_workspace,
            executor=exec_peek_notes,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_peek_notes_feedback),),
        ),
        RegisteredTool(
            name="search_existing_events",
            description=tool_description_from_model(SearchExistingEventsArguments),
            arguments_model=SearchExistingEventsArguments,
            handler=keep_workspace,
            executor=exec_search_events,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_search_events_feedback),),
        ),
        RegisteredTool(
            name="submit_trace_result",
            description=tool_description_from_model(SubmitTraceResultArguments),
            arguments_model=SubmitTraceResultArguments,
            handler=keep_workspace,
            parser=_parse_trace_arguments,
            executor=exec_submit_trace,
            return_types=("ordinary",),
            retry_guidance=(
                "提交失败会撤销先前暂存结果。请确保 matched_relay_ids 均经本轮窗口探查、"
                "因果边单根有向连通无环且不超时间边界、merge_join 至少 2 个父节点、"
                "indirect_handoff 必附真实未撤回 evidence_note_id，且 title/summary/reason 为不含敏感原文的字符串（勿传 null）。"
            ),
            hooks=(FeedbackOnlyHook(_render_submit_trace_feedback),),
        ),
    )
