"""relay_miner 后台挖掘运行时：共享 AgentRuntime 原子步骤、全局调度 Agent 与双模式复用。"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from agent_core import PromptOptions, TreeAgent

from app.agent.wisp.runtime import DISABLED_INBOX_POLICY, WispAgentManager
from app.model import (
    EventEdgeRecord,
    EventItemInput,
    EventItemRole,
    EventRecord,
    RelayRecord,
    ensure_utc_datetime,
    new_uuid_v4,
    render_event_dag_skeleton,
    validate_and_resolve_event_dag,
    validate_stage2_findings,
)
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.errors import BusinessConflictError
from app.service.event import EventService
from app.service.guidance_note import GuidanceNoteService
from app.service.work_note import WorkNoteService

from .contracts import (
    FreezeSnapshotInput,
    FreezeSnapshotOutput,
    MineNextNewEventInput,
    MineNextNewEventOutput,
    RelayMinerRunOptions,
    RelayMinerRunResult,
    SweepOrExtendEventInput,
    SweepOrExtendEventOutput,
    VerifyStagingEventInput,
    VerifyStagingEventOutput,
)
from .prompts import (
    CLOSURE_VERIFIER_ROLE_PROMPT,
    GLOBAL_MINER_ROLE_PROMPT,
    RELAY_TRACER_ROLE_PROMPT,
    STAGE2_INVESTIGATOR_ROLE_PROMPT,
)
from .tool import (
    ClosureVerdict,
    FrozenAvatarPool,
    GlobalMinerSessionState,
    HARD_MAX_TRACE_NODES,
    Stage2Submission,
    TraceDecision,
    build_closure_verifier_tools,
    build_global_miner_tools,
    build_relay_tracer_tools,
    build_stage2_investigator_tools,
    collect_all_string_leaves,
    heartbeat_keepalive,
    validate_stage2_employee_ids,
)

logger = logging.getLogger(__name__)

HeartbeatFn = Callable[[str], None]


class TracerIncompleteError(RuntimeError):
    """追溯子 Agent 未提交有效 submit_trace_result 时抛出（可重试；重试耗尽即安全停止，严禁静默放行）。"""


def build_event_idempotency_key(run_id: str, seed_relay_id: str) -> str:
    """生成不超过 128 字符且绝不截断 seed_relay_id 的新建事件幂等键。"""
    plain = f"{run_id}:{seed_relay_id}"
    if len(plain) <= 128:
        return plain
    digest = hashlib.sha256(f"{run_id}\x1f{seed_relay_id}".encode("utf-8")).hexdigest()[:32]
    return f"ev:{digest}:{seed_relay_id}"


def _parse_iso_utc(raw: Any) -> datetime | None:
    if raw is None or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text or text.lower() == "null":
        return None
    try:
        return ensure_utc_datetime(datetime.fromisoformat(text))
    except ValueError:
        return None


def _build_item_inputs(
    relays: Sequence[RelayRecord],
    *,
    role_overrides: dict[str, EventItemRole] | None = None,
    default_role: EventItemRole | None = None,
    base_hop_order: int = 0,
) -> list[EventItemInput]:
    ordered = sorted(relays, key=lambda r: (r.created_at, r.hop_count, r.relay_id))
    overrides = role_overrides or {}
    items: list[EventItemInput] = []
    total = len(ordered)
    for idx, relay in enumerate(ordered):
        if relay.relay_id in overrides:
            role: EventItemRole = overrides[relay.relay_id]
        elif default_role is not None:
            role = default_role
        elif idx == 0:
            role = "root_seed"
        elif idx == total - 1:
            role = "leaf"
        else:
            role = "intermediate"
        items.append(EventItemInput(relay_id=relay.relay_id, role_in_event=role, hop_order=base_hop_order + idx))
    return items


def _exclude_ids(remaining: Sequence[str], claimed: set[str]) -> list[str]:
    return [rid for rid in remaining if rid not in claimed]


def _default_event_title(seed: RelayRecord) -> str:
    raw = " ".join(seed.summary.strip().split())
    return (raw[:48] if raw else f"协作事件 {seed.relay_id[:8]}").strip()


def _has_complete_root_leaf_evidence(
    *,
    root_employee_ids: Sequence[str],
    leaf_employee_ids: Sequence[str],
    consulted_employee_ids: Sequence[str],
) -> bool:
    roots = {e.strip() for e in root_employee_ids if e and e.strip()}
    leaves = {e.strip() for e in leaf_employee_ids if e and e.strip()}
    consulted = {e.strip() for e in consulted_employee_ids if e and e.strip()}
    return bool(roots) and roots.issubset(consulted) and leaves.issubset(consulted)


class RelayMinerService:
    """复用共享 AgentRuntime 的后台跨员工交互事件链挖掘服务（零 Neo4j 写入、零自研工具循环）。"""

    def __init__(
        self,
        *,
        wisp_manager: WispAgentManager,
        employee_repo: EmployeeRepository,
        relay_repo: RelayRepository,
        work_note_service: WorkNoteService,
        artifact_service: ArtifactService,
        guidance_service: GuidanceNoteService,
        event_service: EventService,
        guidance_max_active: int = 5,
        heartbeat_interval_seconds: float = 15.0,
    ) -> None:
        self._wisp_manager = wisp_manager
        self._employee_repo = employee_repo
        self._relay_repo = relay_repo
        self._work_note_service = work_note_service
        self._artifact_service = artifact_service
        self._guidance_service = guidance_service
        self._event_service = event_service
        self._guidance_max_active = guidance_max_active
        self._heartbeat_interval_seconds = heartbeat_interval_seconds

    async def _run_ephemeral_agent(
        self,
        *,
        kind: str,
        role: str,
        tools: Sequence[Any],
        prompt: str,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> Any:
        """统一通过 agent-core AgentRuntime 创建临时内存会话，等待模型期间周期性保活心跳并确保关闭。"""
        runtime = self._wisp_manager._require_runtime()
        if on_heartbeat is not None:
            on_heartbeat(f"agent:{kind}:open")
        agent: TreeAgent | None = None
        try:
            agent = await runtime.create(
                tree_id=f"relay-miner-{kind}-{new_uuid_v4()}",
                role=role,
                tools=tuple(tools),
                persist_new_nodes=False,
                execution_mode="queue",
                prompt_options=PromptOptions(workspace=False),
                dynamic_context_provider=None,
                auto_index_memory=False,
                inbox_policy=DISABLED_INBOX_POLICY,
            )
            task = await agent.generate(prompt, source="business", preview=False)
            async with heartbeat_keepalive(
                on_heartbeat,
                f"agent:{kind}",
                interval_seconds=self._heartbeat_interval_seconds,
            ):
                result = await task.result()
            if on_heartbeat is not None:
                on_heartbeat(f"agent:{kind}:done")
            return result
        finally:
            if agent is not None:
                await agent.close()

    async def _run_tracer(
        self,
        *,
        mode: Literal["new_event", "sweep", "extend"],
        prompt: str,
        cutoff_at: datetime,
        default_since: datetime,
        allowed_frozen_relay_ids: set[str] | frozenset[str],
        options: RelayMinerRunOptions,
        seed_relays: Sequence[RelayRecord] = (),
        seed_employee_ids: Sequence[str] = (),
        existing_relays: Sequence[RelayRecord] = (),
        existing_edges: Sequence[EventEdgeRecord] = (),
        current_event_id: str | None = None,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> TraceDecision:
        decision = TraceDecision()
        tools = build_relay_tracer_tools(
            mode=mode,
            cutoff_at=cutoff_at,
            default_since=default_since,
            default_lookahead_hours=options.lookahead_hours,
            allowed_frozen_relay_ids=allowed_frozen_relay_ids,
            max_trace_nodes=options.max_trace_nodes,
            max_trace_depth=options.max_trace_depth,
            relay_repo=self._relay_repo,
            work_note_service=self._work_note_service,
            event_service=self._event_service,
            decision=decision,
            seed_relays=seed_relays,
            seed_employee_ids=seed_employee_ids,
            existing_relays=existing_relays,
            existing_edges=existing_edges,
            current_event_id=current_event_id,
            artifact_service=self._artifact_service,
            on_heartbeat=on_heartbeat,
        )
        await self._run_ephemeral_agent(
            kind=f"tracer-{mode}",
            role=RELAY_TRACER_ROLE_PROMPT,
            tools=tools,
            prompt=prompt,
            on_heartbeat=on_heartbeat,
        )
        return decision

    async def _run_stage2_investigator(
        self,
        *,
        run_id: str,
        event: EventRecord,
        focus_questions: Sequence[str],
        dry_run: bool,
        cutoff_at: datetime | None = None,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> Stage2Submission:
        submission = Stage2Submission()
        async with FrozenAvatarPool(
            wisp_manager=self._wisp_manager,
            employee_repo=self._employee_repo,
            source_event_id=event.event_id,
            cutoff_at=cutoff_at,
            sealed_guard=submission.sealed_guard,
            on_heartbeat=on_heartbeat,
            heartbeat_interval_seconds=self._heartbeat_interval_seconds,
        ) as avatar_pool:
            tools = build_stage2_investigator_tools(
                run_id=run_id,
                event_id=event.event_id,
                dry_run=dry_run,
                avatar_pool=avatar_pool,
                artifact_service=self._artifact_service,
                guidance_service=self._guidance_service,
                guidance_max_active=self._guidance_max_active,
                submission=submission,
                employee_repo=self._employee_repo,
                relay_repo=self._relay_repo,
                default_anchor_employee_id=(
                    event.root_employee_ids[0] if event.root_employee_ids else None
                ),
                cutoff_at=cutoff_at,
                on_heartbeat=on_heartbeat,
            )
            focus_text = (
                "\n".join(f"- {q}" for q in focus_questions)
                if focus_questions
                else "- 还原各方信息增量、卡点瓶颈与脱敏证据指针。"
            )
            prompt = (
                f"请对事件 {event.event_id}（标题：{event.title}）执行 Stage 2 现场还原求证。\n"
                f"参与员工：{', '.join(event.participant_ids)}\n"
                f"根员工：{', '.join(event.root_employee_ids)} | 叶员工：{', '.join(event.leaf_employee_ids)}\n"
                f"当前脱敏摘要：{event.summary}\n"
                f"重点求证问题：\n{focus_text}\n"
                "提示：可多轮向相关员工冻结分身交叉核对并按需分段只读查看原件；"
                "提交前务必完成语义脱敏，evidence_refs 仅允许 work_note_id 或 artifact_id 指针。"
            )
            await self._run_ephemeral_agent(
                kind="stage2",
                role=STAGE2_INVESTIGATOR_ROLE_PROMPT,
                tools=tools,
                prompt=prompt,
                on_heartbeat=on_heartbeat,
            )
        return submission

    async def _persist_stage2_submission(
        self,
        event: EventRecord,
        submission: Stage2Submission,
    ) -> EventRecord:
        """Stage 2 最终持久化统一边界：二次强校结构枚举、真实员工白名单与全字段递归脱敏守卫。"""
        cleaned_summary = submission.summary.strip()[:1000]
        try:
            validated = validate_stage2_findings(submission.findings)
            await validate_stage2_employee_ids(validated, self._employee_repo)
            submission.sealed_guard.assert_clean(
                collect_all_string_leaves({"summary": cleaned_summary, "findings": validated})
            )
        except Exception:
            submission.submitted = False
            raise
        return await self._event_service.update_stage2_result(
            event.event_id,
            expected_version=event.version,
            stage2_status=submission.stage2_status,
            stage2_findings=validated,
            summary=cleaned_summary or None,
        )

    async def freeze_snapshot(self, req: FreezeSnapshotInput) -> FreezeSnapshotOutput:
        """检查点 1（Step 0）：按固定 cutoff_at 键集分页全量有序冻结 S_frozen 与全部暂存事件。"""
        cutoff_at = (
            _parse_iso_utc(req.cutoff_at_iso)
            or _parse_iso_utc(req.options.cutoff_at_iso)
            or datetime.now(timezone.utc)
        )
        unclaimed = await self._relay_repo.list_all_unclaimed_for_miner(
            cutoff_at,
            fresh_grace_minutes=req.options.fresh_grace_minutes,
        )
        staging = await self._event_service.list_all_open_staging_events()
        return FreezeSnapshotOutput(
            run_id=req.run_id,
            cutoff_at_iso=cutoff_at.isoformat(),
            frozen_relay_ids=[r.relay_id for r in unclaimed],
            staging_event_ids=[e.event_id for e in staging],
        )

    async def verify_staging_event(
        self,
        req: VerifyStagingEventInput,
        *,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> VerifyStagingEventOutput:
        """检查点 2（Step 1a）：严格以 cutoff_at 截断活动判定与水位，并强制真实根/叶问询证据。"""
        cutoff_at = _parse_iso_utc(req.cutoff_at_iso) or datetime.now(timezone.utc)
        event = await self._event_service.get_event(req.event_id)
        if event is None or event.status not in {"open", "awaiting_closure"}:
            return VerifyStagingEventOutput(
                event_id=req.event_id,
                decision="skip_terminal",
                reason="skip_terminal",
                initial_status=event.status if event is not None else "missing",
                skipped_avatar=True,
            )

        root_and_leaf_ids = list(dict.fromkeys([*event.root_employee_ids, *event.leaf_employee_ids]))
        prev_last_checked = _parse_iso_utc(event.closure_check.get("last_checked_at"))
        prev_watermark = _parse_iso_utc(event.closure_check.get("root_leaf_activity_watermark"))
        prev_next_check = _parse_iso_utc(event.closure_check.get("next_check_after"))

        if prev_last_checked is not None and prev_watermark is not None and req.options.closure_check_cooldown_hours > 0:
            computed_deadline = prev_last_checked + timedelta(hours=req.options.closure_check_cooldown_hours)
            effective_deadline = min(prev_next_check, computed_deadline) if prev_next_check is not None else computed_deadline
            # 仅统计 (prev_watermark, cutoff_at] 窗口内活动，杜绝偷看 cutoff_at 之后的未来活动。
            has_activity = await self._event_service.has_root_or_leaf_activity_since(
                root_and_leaf_ids,
                prev_watermark,
                up_to=cutoff_at,
            )
            if not has_activity and cutoff_at < effective_deadline:
                return VerifyStagingEventOutput(
                    event_id=event.event_id,
                    decision="skip_no_activity",
                    reason="skip_no_activity",
                    initial_status=event.status,
                    activity_watermark_iso=prev_watermark.isoformat(),
                    next_check_after_iso=effective_deadline.isoformat(),
                    skipped_avatar=True,
                )

        verdict = ClosureVerdict()
        async with FrozenAvatarPool(
            wisp_manager=self._wisp_manager,
            employee_repo=self._employee_repo,
            source_event_id=event.event_id,
            cutoff_at=cutoff_at,
            sealed_guard=verdict.sealed_guard,
            on_heartbeat=on_heartbeat,
            heartbeat_interval_seconds=self._heartbeat_interval_seconds,
        ) as avatar_pool:
            tools = build_closure_verifier_tools(
                run_id=req.run_id,
                event_id=event.event_id,
                dry_run=req.options.dry_run,
                avatar_pool=avatar_pool,
                artifact_service=self._artifact_service,
                guidance_service=self._guidance_service,
                guidance_max_active=self._guidance_max_active,
                verdict=verdict,
                required_root_employee_ids=event.root_employee_ids,
                required_leaf_employee_ids=event.leaf_employee_ids,
                cutoff_at=cutoff_at,
                on_heartbeat=on_heartbeat,
            )
            prompt = (
                f"请核实遗留事件 {event.event_id}（当前状态：{event.status}，标题：{event.title}）是否已经办结闭环。\n"
                f"根员工（必须真实问询并确认闭环）：{', '.join(event.root_employee_ids)}\n"
                f"叶员工（必须真实问询并确认无未完阻塞）：{', '.join(event.leaf_employee_ids)}\n"
                f"当前脱敏摘要：{event.summary}\n"
                "提示：请先调用 consult_employee_avatar 问询全部根与叶员工冻结分身，再提交结案裁定。"
            )
            await self._run_ephemeral_agent(
                kind="verify",
                role=CLOSURE_VERIFIER_ROLE_PROMPT,
                tools=tools,
                prompt=prompt,
                on_heartbeat=on_heartbeat,
            )
            consulted = list(avatar_pool.consulted_employee_ids)

        final_decision = verdict.decision if verdict.submitted else "awaiting_closure"
        root_ok = bool(verdict.root_confirmed)
        leaf_ok = bool(verdict.leaf_all_clear)
        safe_code = verdict.safe_code if verdict.submitted else "no_verdict_submitted"

        if final_decision == "confirmed_done":
            evidence_ok = _has_complete_root_leaf_evidence(
                root_employee_ids=event.root_employee_ids,
                leaf_employee_ids=event.leaf_employee_ids,
                consulted_employee_ids=consulted,
            )
            if not (root_ok and leaf_ok and evidence_ok):
                final_decision = "still_open"
                safe_code = "insufficient_root_leaf_evidence"

        # 活动水位严格截断在 cutoff_at，绝不推进到未来导致下轮漏核中途新增动态。
        watermark = cutoff_at
        next_check_after = cutoff_at + timedelta(hours=req.options.closure_check_cooldown_hours)

        return VerifyStagingEventOutput(
            event_id=event.event_id,
            decision=final_decision,
            root_confirmed=root_ok,
            leaf_all_clear=leaf_ok,
            reason=safe_code,
            initial_status=event.status,
            activity_watermark_iso=watermark.isoformat(),
            next_check_after_iso=next_check_after.isoformat(),
            consulted_employee_ids=consulted,
            guidance_ids_created=list(verdict.guidance_ids_created),
            skipped_avatar=False,
        )

    async def sweep_or_extend_event(
        self,
        req: SweepOrExtendEventInput,
        *,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> SweepOrExtendEventOutput:
        """检查点 3（Step 1b）：归档端二次强校问询证据、收尾提交门禁与 1B 提交后重试完全幂等。"""
        cutoff_at = _parse_iso_utc(req.cutoff_at_iso) or datetime.now(timezone.utc)
        remaining = list(req.remaining_frozen_ids)
        remaining_set = set(remaining)
        event = await self._event_service.get_event(req.event_id)
        if event is None:
            return SweepOrExtendEventOutput(
                event_id=req.event_id,
                action="skipped_missing",
                final_status="missing",
                remaining_frozen_ids=remaining,
            )

        existing_items = await self._event_service.list_event_items(event.event_id)
        existing_item_ids = {it.relay_id for it in existing_items}
        claimed_by_this_run = [it.relay_id for it in existing_items if it.claimed_by_run_id == req.run_id]

        # 重试幂等守卫：若事件在上次落库后回报前已归档/合并，直接剔除已认领 ID 返回。
        if event.status == "done":
            return SweepOrExtendEventOutput(
                event_id=event.event_id,
                action="archived_done",
                final_status="done",
                claimed_relay_ids=[rid for rid in remaining if rid in existing_item_ids],
                remaining_frozen_ids=_exclude_ids(remaining, existing_item_ids),
            )
        if event.status == "merged":
            # 保持源事件 wisp_event_items 溯源不变；沿 merged_into_event_id 链按 run_id 恢复本轮合并带入的 extra_items 认领集合。
            merged_claimed_ids = set(existing_item_ids)
            visited_merged: set[str] = {event.event_id}
            target_id = event.merged_into_event_id
            while target_id and target_id not in visited_merged:
                visited_merged.add(target_id)
                tgt_items = await self._event_service.list_event_items(target_id)
                for it in tgt_items:
                    if it.claimed_by_run_id == req.run_id:
                        merged_claimed_ids.add(it.relay_id)
                tgt_ev = await self._event_service.get_event(target_id)
                if tgt_ev is None or tgt_ev.status != "merged":
                    break
                target_id = tgt_ev.merged_into_event_id
            return SweepOrExtendEventOutput(
                event_id=event.event_id,
                action="merged",
                final_status="merged",
                claimed_relay_ids=[rid for rid in remaining if rid in merged_claimed_ids],
                remaining_frozen_ids=_exclude_ids(remaining, merged_claimed_ids),
                merged_into_event_id=event.merged_into_event_id,
            )

        verdict = req.decision
        wants_done = verdict.decision == "confirmed_done"
        evidence_ok = _has_complete_root_leaf_evidence(
            root_employee_ids=event.root_employee_ids,
            leaf_employee_ids=event.leaf_employee_ids,
            consulted_employee_ids=verdict.consulted_employee_ids,
        )
        if wants_done and not (verdict.root_confirmed and verdict.leaf_all_clear and evidence_ok):
            return SweepOrExtendEventOutput(
                event_id=event.event_id,
                action="rejected_unverified",
                final_status=event.status,
                remaining_frozen_ids=remaining,
            )

        is_confirmed_done = wants_done and verdict.root_confirmed and verdict.leaf_all_clear and evidence_ok
        claimed_total: list[str] = []
        guidance_created: list[str] = list(verdict.guidance_ids_created)
        reopened = False
        stage2_updated = False
        default_since = (event.first_relay_at or event.created_at) - timedelta(hours=1)
        base_hop = max((it.hop_order for it in existing_items), default=-1) + 1
        existing_relays = await self._relay_repo.list_by_ids_for_miner(list(existing_item_ids))
        existing_edges = await self._event_service.list_event_edges(event.event_id)
        topo = await self._event_service.get_event_topology(event.event_id)
        skeleton_text = render_event_dag_skeleton(
            existing_items,
            {r.relay_id: r for r in existing_relays},
            existing_edges,
            topo.open_tip_relay_ids,
        )
        seed_emps = list(dict.fromkeys([*event.root_employee_ids, *event.leaf_employee_ids]))

        if is_confirmed_done:
            # 分支 1A：若本轮已收尾落库（崩溃重试），跳过重复 sweep；否则先收尾且要求 tracer 必须有效提交。
            if claimed_by_this_run:
                claimed_set = set(claimed_by_this_run)
                claimed_total.extend(rid for rid in remaining if rid in claimed_set)
                remaining = _exclude_ids(remaining, claimed_set)
                remaining_set = set(remaining)
            elif remaining:
                sweep_prompt = (
                    f"遗留事件 {event.event_id}（标题：{event.title}）已由全部根/叶节点分身确认办结。\n"
                    f"参与员工：{', '.join(event.participant_ids)} | 叶员工：{', '.join(event.leaf_employee_ids)}\n"
                    f"冻结边界：{cutoff_at.isoformat()}\n"
                    f"{skeleton_text}\n"
                    "请先通过 inspect_employee_window 检查边界内员工是否有该链的大结局尾项，再调用 submit_trace_result 提交"
                    "（确认无尾项时传空数组；有新增请按骨架填 edge_attachments）。"
                )
                trace = await self._run_tracer(
                    mode="sweep",
                    prompt=sweep_prompt,
                    cutoff_at=cutoff_at,
                    default_since=default_since,
                    allowed_frozen_relay_ids=remaining_set,
                    options=req.options,
                    seed_relays=existing_relays,
                    seed_employee_ids=seed_emps,
                    existing_relays=existing_relays,
                    existing_edges=existing_edges,
                    current_event_id=event.event_id,
                    on_heartbeat=on_heartbeat,
                )
                if not trace.submitted:
                    raise TracerIncompleteError(
                        f"分支 1A 收尾追溯未提交有效 submit_trace_result（event_id={event.event_id}），禁止放行尾项进入 Step 2。"
                    )
                sweep_ids = [rid for rid in trace.matched_relay_ids if rid in remaining_set]
                if sweep_ids:
                    claimed_total.extend(sweep_ids)
                    remaining = _exclude_ids(remaining, set(sweep_ids))
                    remaining_set = set(remaining)
                    if not req.options.dry_run:
                        sweep_relays = await self._relay_repo.list_by_ids_for_miner(sweep_ids)
                        item_inputs = _build_item_inputs(
                            sweep_relays,
                            role_overrides=trace.roles,
                            default_role="leaf",
                            base_hop_order=base_hop,
                        )
                        commit = await self._event_service.append_event(
                            event.event_id,
                            expected_version=event.version,
                            items=item_inputs,
                            edges=trace.edges if trace.edge_attachments_explicit else None,
                            cutoff_at=cutoff_at,
                            summary=trace.summary or None,
                            claimed_by_run_id=req.run_id,
                        )
                        event = commit.event

            if req.options.stage2_enabled and event.stage2_status == "pending":
                sub = await self._run_stage2_investigator(
                    run_id=req.run_id,
                    event=event,
                    focus_questions=("结案归档前补齐关键参与人信息增量、瓶颈与脱敏证据指针。",),
                    dry_run=req.options.dry_run,
                    cutoff_at=cutoff_at,
                    on_heartbeat=on_heartbeat,
                )
                guidance_created.extend(g for g in sub.guidance_ids_created if g not in guidance_created)
                if sub.submitted and not req.options.dry_run:
                    event = await self._persist_stage2_submission(event, sub)
                    stage2_updated = True

            if not req.options.dry_run:
                closure_payload = {
                    "run_id": req.run_id,
                    "step1_completed_run_id": req.run_id,
                    "last_checked_at": cutoff_at.isoformat(),
                    "root_leaf_activity_watermark": verdict.activity_watermark_iso or cutoff_at.isoformat(),
                    "next_check_after": None,
                    "root_confirmed": True,
                    "leaf_all_clear": True,
                    "decision": "confirmed_done",
                    "decision_code": verdict.reason,
                    "consulted_employee_ids": list(verdict.consulted_employee_ids),
                }
                event = await self._event_service.record_closure_check(
                    event.event_id,
                    expected_version=event.version,
                    next_status="done",
                    closure_check=closure_payload,
                )

            return SweepOrExtendEventOutput(
                event_id=event.event_id,
                action="archived_done",
                final_status="done" if not req.options.dry_run else event.status,
                claimed_relay_ids=claimed_total,
                remaining_frozen_ids=remaining,
                stage2_updated=stage2_updated,
                guidance_ids_created=guidance_created,
            )

        # 分支 1B 提交后崩溃重试幂等恢复：若本轮已续接认领交互，绝不回写 awaiting_closure、绝不重跑 tracer。
        if claimed_by_this_run:
            claimed_set = set(claimed_by_this_run)
            reopened = event.status == "open" and (
                verdict.initial_status == "awaiting_closure" or verdict.decision == "awaiting_closure"
            )
            return SweepOrExtendEventOutput(
                event_id=event.event_id,
                action="extended",
                final_status=event.status,
                claimed_relay_ids=[rid for rid in remaining if rid in claimed_set],
                remaining_frozen_ids=_exclude_ids(remaining, claimed_set),
                reopened=reopened,
                guidance_ids_created=guidance_created,
            )

        # 若本轮此前已完成 0 新增的 1B 延伸检查，直接复用结果避免重复推理。
        if event.closure_check.get("step1_completed_run_id") == req.run_id:
            return SweepOrExtendEventOutput(
                event_id=event.event_id,
                action="checked_only",
                final_status=event.status,
                remaining_frozen_ids=remaining,
                guidance_ids_created=guidance_created,
            )

        target_status: Literal["open", "awaiting_closure"] = (
            "awaiting_closure" if verdict.decision == "awaiting_closure" else event.status  # type: ignore[assignment]
        )
        if verdict.decision == "still_open":
            target_status = "open"

        if verdict.decision != "skip_no_activity" and not req.options.dry_run:
            if event.closure_check.get("run_id") != req.run_id:
                closure_payload = {
                    "run_id": req.run_id,
                    "last_checked_at": cutoff_at.isoformat(),
                    "root_leaf_activity_watermark": verdict.activity_watermark_iso or cutoff_at.isoformat(),
                    "next_check_after": verdict.next_check_after_iso,
                    "root_confirmed": verdict.root_confirmed,
                    "leaf_all_clear": verdict.leaf_all_clear,
                    "decision": verdict.decision,
                    "decision_code": verdict.reason,
                    "consulted_employee_ids": list(verdict.consulted_employee_ids),
                }
                event = await self._event_service.record_closure_check(
                    event.event_id,
                    expected_version=event.version,
                    next_status=target_status,
                    closure_check=closure_payload,
                )

        if remaining:
            extend_prompt = (
                f"遗留事件 {event.event_id}（状态：{event.status}，标题：{event.title}）尚未确认办结。\n"
                f"参与员工：{', '.join(event.participant_ids)} | 叶员工：{', '.join(event.leaf_employee_ids)}\n"
                f"冻结边界：{cutoff_at.isoformat()}\n"
                f"{skeleton_text}\n"
                "请通过 inspect_employee_window 向下延伸检索属于该事件的后续交互；新增交互请通过 edge_attachments 精准挂接到骨架中对应的活跃分支末端父节点；若命中与另一活跃事件重合可填写 merge_target_event_id。"
            )
            trace = await self._run_tracer(
                mode="extend",
                prompt=extend_prompt,
                cutoff_at=cutoff_at,
                default_since=default_since,
                allowed_frozen_relay_ids=remaining_set,
                options=req.options,
                seed_relays=existing_relays,
                seed_employee_ids=seed_emps,
                existing_relays=existing_relays,
                existing_edges=existing_edges,
                current_event_id=event.event_id,
                on_heartbeat=on_heartbeat,
            )
            if not trace.submitted:
                raise TracerIncompleteError(
                    f"分支 1B 延伸追溯未提交有效 submit_trace_result（event_id={event.event_id}），拒绝静默标记已探查。"
                )
            ext_ids = [rid for rid in trace.matched_relay_ids if rid in remaining_set]
            wants_merge = bool(trace.merge_target_event_id and trace.merge_target_event_id != event.event_id)
            if wants_merge:
                if req.options.dry_run:
                    return SweepOrExtendEventOutput(
                        event_id=event.event_id,
                        action="merged",
                        final_status=event.status,
                        claimed_relay_ids=ext_ids,
                        remaining_frozen_ids=_exclude_ids(remaining, set(ext_ids)),
                        merged_into_event_id=trace.merge_target_event_id,
                        guidance_ids_created=guidance_created,
                    )
                target = await self._event_service.get_event(trace.merge_target_event_id)  # type: ignore[arg-type]
                if target is not None and target.status in {"open", "awaiting_closure"}:
                    extra_item_inputs: list[EventItemInput] = []
                    if ext_ids:
                        ext_relays = await self._relay_repo.list_by_ids_for_miner(ext_ids)
                        extra_item_inputs = _build_item_inputs(
                            ext_relays,
                            role_overrides=trace.roles,
                            default_role="followup",
                            base_hop_order=base_hop,
                        )
                    updated_target, _ = await self._event_service.merge_events(
                        source_event_id=event.event_id,
                        target_event_id=target.event_id,
                        source_expected_version=event.version,
                        target_expected_version=target.version,
                        extra_items=extra_item_inputs,
                        bridge_edges=trace.edges if trace.edge_attachments_explicit else None,
                        cutoff_at=cutoff_at,
                        merged_summary=trace.summary or None,
                        claimed_by_run_id=req.run_id,
                    )
                    claimed_total.extend(ext_ids)
                    remaining = _exclude_ids(remaining, set(ext_ids))
                    return SweepOrExtendEventOutput(
                        event_id=event.event_id,
                        action="merged",
                        final_status="merged",
                        claimed_relay_ids=claimed_total,
                        remaining_frozen_ids=remaining,
                        merged_into_event_id=updated_target.event_id,
                        reopened=(target.status == "awaiting_closure"),
                        guidance_ids_created=guidance_created,
                    )
            elif ext_ids:
                claimed_total.extend(ext_ids)
                remaining = _exclude_ids(remaining, set(ext_ids))
                remaining_set = set(remaining)
                if not req.options.dry_run:
                    ext_relays = await self._relay_repo.list_by_ids_for_miner(ext_ids)
                    item_inputs = _build_item_inputs(
                        ext_relays,
                        role_overrides=trace.roles,
                        default_role="followup",
                        base_hop_order=base_hop,
                    )
                    commit = await self._event_service.append_event(
                        event.event_id,
                        expected_version=event.version,
                        items=item_inputs,
                        edges=trace.edges if trace.edge_attachments_explicit else None,
                        cutoff_at=cutoff_at,
                        summary=trace.summary or None,
                        claimed_by_run_id=req.run_id,
                    )
                    event = commit.event
                    reopened = commit.reopened

        if not claimed_total and verdict.decision != "skip_no_activity" and not req.options.dry_run:
            marked = dict(event.closure_check)
            marked["step1_completed_run_id"] = req.run_id
            event = await self._event_service.record_closure_check(
                event.event_id,
                expected_version=event.version,
                next_status=event.status,  # type: ignore[arg-type]
                closure_check=marked,
            )

        action = "extended" if claimed_total else "checked_only"
        return SweepOrExtendEventOutput(
            event_id=event.event_id,
            action=action,
            final_status=event.status,
            claimed_relay_ids=claimed_total,
            remaining_frozen_ids=remaining,
            reopened=reopened,
            guidance_ids_created=guidance_created,
        )

    async def mine_next_new_event(
        self,
        req: MineNextNewEventInput,
        *,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> MineNextNewEventOutput:
        """检查点 4（Step 2）：取队头 → 硬链折叠（受节点上限）→ 服务端有界 BFS → Stage 2 → 幂等落库。"""
        remaining = list(req.remaining_frozen_ids)
        if not remaining:
            return MineNextNewEventOutput(
                seed_relay_id="",
                event_id=None,
                action="empty",
                remaining_frozen_ids=[],
            )
        cutoff_at = _parse_iso_utc(req.cutoff_at_iso) or datetime.now(timezone.utc)
        remaining_set = set(remaining)
        seed_relay_id = remaining[0]
        idem_key = build_event_idempotency_key(req.run_id, seed_relay_id)
        guidance_created: list[str] = []

        # 幂等守卫 1：检测「MySQL 已提交但回报 Temporal 前崩溃」，复用原事件避免重复。
        existing = await self._event_service.get_by_idempotency_key(idem_key)
        if existing is not None:
            event = existing.event
            claimed_set = {it.relay_id for it in existing.items}
            stage2_status = event.stage2_status
            if req.options.stage2_enabled and event.stage2_status == "pending" and not req.options.dry_run:
                sub = await self._run_stage2_investigator(
                    run_id=req.run_id,
                    event=event,
                    focus_questions=("补齐上次中断前尚未落库的 Stage 2 现场还原结论。",),
                    dry_run=False,
                    cutoff_at=cutoff_at,
                    on_heartbeat=on_heartbeat,
                )
                guidance_created.extend(g for g in sub.guidance_ids_created if g not in guidance_created)
                if sub.submitted:
                    event = await self._persist_stage2_submission(event, sub)
                    stage2_status = event.stage2_status
            return MineNextNewEventOutput(
                seed_relay_id=seed_relay_id,
                event_id=event.event_id,
                action="deduplicated_existing",
                claimed_relay_ids=[rid for rid in remaining if rid in claimed_set],
                remaining_frozen_ids=_exclude_ids(remaining, claimed_set),
                deduplicated=True,
                stage2_status=stage2_status,
                guidance_ids_created=guidance_created,
            )

        # 幂等守卫 2：若队头 relay 已被其他分支/合并认领，跳过不重开。
        claimed_info = await self._event_service.get_claimed_event_for_relay(seed_relay_id)
        if claimed_info is not None:
            claimed_event_id = claimed_info[0]
            items = await self._event_service.list_event_items(claimed_event_id)
            claimed_set = {it.relay_id for it in items} | {seed_relay_id}
            return MineNextNewEventOutput(
                seed_relay_id=seed_relay_id,
                event_id=claimed_event_id,
                action="already_claimed",
                claimed_relay_ids=[rid for rid in remaining if rid in claimed_set],
                remaining_frozen_ids=_exclude_ids(remaining, claimed_set),
                deduplicated=True,
            )

        seed = await self._relay_repo.get_by_id_for_miner(seed_relay_id)
        if seed is None:
            return MineNextNewEventOutput(
                seed_relay_id=seed_relay_id,
                event_id=None,
                action="skipped_missing",
                remaining_frozen_ids=_exclude_ids(remaining, {seed_relay_id}),
            )

        # 1. 硬链自动折叠（硬受限于节点上限）。
        effective_max_nodes = max(1, min(int(req.options.max_trace_nodes), HARD_MAX_TRACE_NODES))
        corr_relays = await self._relay_repo.list_by_correlation_for_miner(
            seed.correlation_id,
            cutoff_at=cutoff_at,
        )
        hard_chain = [r for r in corr_relays if r.relay_id in remaining_set]
        if all(r.relay_id != seed.relay_id for r in hard_chain):
            hard_chain.insert(0, seed)
        hard_chain = hard_chain[:effective_max_nodes]
        if all(r.relay_id != seed.relay_id for r in hard_chain):
            hard_chain[0] = seed
        hard_chain_ids = [r.relay_id for r in hard_chain]

        # 2. 向后追溯子 Agent 服务端有界 BFS。
        participants = list(dict.fromkeys(eid for r in hard_chain for eid in (r.from_employee_id, r.to_employee_id)))
        hard_skeleton = ""
        if len(hard_chain) > 1:
            hc_map = {r.relay_id: r for r in hard_chain}
            hc_dag = validate_and_resolve_event_dag(
                relays_map=hc_map,
                existing_relay_ids=frozenset(),
                existing_edges=(),
                proposed_edges=None,
                allow_legacy_backfill=True,
                require_connected=False,
            )
            hc_items = [
                EventItemInput(relay_id=rid, role_in_event="root_seed" if d == 0 else "intermediate", hop_order=d)
                for rid, d in hc_dag.node_depths.items()
            ]
            hard_skeleton = "\n" + render_event_dag_skeleton(
                hc_items,
                hc_map,
                hc_dag.edges,
                hc_dag.open_tip_relay_ids,
            )
        prompt = (
            f"请从种子交互 {seed.relay_id}（correlation_id={seed.correlation_id}）出发，挖掘一条新的跨员工交互事件链。\n"
            f"已硬折叠同链节点：{', '.join(hard_chain_ids)}\n"
            f"初始参与员工：{', '.join(participants)}\n"
            f"种子摘要：{seed.summary}\n"
            f"冻结边界：{cutoff_at.isoformat()} | 节点上限：{effective_max_nodes} | 跳数上限：{min(req.options.max_trace_depth, 6)}"
            f"{hard_skeleton}\n"
            "提示：请先调用 inspect_employee_window 探查相邻员工，再调用 submit_trace_result 提交（分支、回传、合流或口头转交请填写 edge_attachments）。"
        )
        trace = await self._run_tracer(
            mode="new_event",
            prompt=prompt,
            cutoff_at=cutoff_at,
            default_since=seed.created_at - timedelta(hours=1),
            allowed_frozen_relay_ids=remaining_set,
            options=req.options,
            seed_relays=hard_chain,
            seed_employee_ids=participants,
            on_heartbeat=on_heartbeat,
        )
        if not trace.submitted:
            raise TracerIncompleteError(
                f"Step 2 新链追溯未提交有效 submit_trace_result（seed_relay_id={seed_relay_id}），拒绝静默落库。"
            )

        merged_ids = list(
            dict.fromkeys([*hard_chain_ids, *(rid for rid in trace.matched_relay_ids if rid in remaining_set)])
        )[:effective_max_nodes]
        merged_set = set(merged_ids)
        all_relays = await self._relay_repo.list_by_ids_for_miner(merged_ids)
        item_inputs = _build_item_inputs(all_relays, role_overrides=trace.roles)
        title = trace.title or _default_event_title(seed)
        summary = trace.summary or seed.summary[:300]

        if req.options.dry_run:
            return MineNextNewEventOutput(
                seed_relay_id=seed_relay_id,
                event_id=None,
                action="dry_run_preview",
                claimed_relay_ids=merged_ids,
                remaining_frozen_ids=_exclude_ids(remaining, merged_set),
                merged_into_event_id=trace.merge_target_event_id,
                stage2_status="skipped",
            )

        if trace.merge_target_event_id:
            target = await self._event_service.get_event(trace.merge_target_event_id)
            if target is not None and target.status in {"open", "awaiting_closure"}:
                existing_items = await self._event_service.list_event_items(target.event_id)
                base_hop = max((it.hop_order for it in existing_items), default=-1) + 1
                append_inputs = _build_item_inputs(
                    all_relays,
                    role_overrides=trace.roles,
                    default_role="merge_join",
                    base_hop_order=base_hop,
                )
                commit = await self._event_service.append_event(
                    target.event_id,
                    expected_version=target.version,
                    items=append_inputs,
                    edges=trace.edges if trace.edge_attachments_explicit else None,
                    cutoff_at=cutoff_at,
                    allow_prepend_root=True,
                    summary=trace.summary or None,
                    claimed_by_run_id=req.run_id,
                )
                return MineNextNewEventOutput(
                    seed_relay_id=seed_relay_id,
                    event_id=commit.event.event_id,
                    action="merged_into_existing",
                    claimed_relay_ids=merged_ids,
                    remaining_frozen_ids=_exclude_ids(remaining, merged_set),
                    merged_into_event_id=commit.event.event_id,
                    stage2_status=commit.event.stage2_status,
                )

        need_stage2 = bool(req.options.stage2_enabled and trace.needs_stage2)
        try:
            commit = await self._event_service.create_event(
                title=title,
                summary=summary,
                items=item_inputs,
                edges=trace.edges if trace.edge_attachments_explicit else None,
                cutoff_at=cutoff_at,
                status="open",
                stage2_status="pending" if need_stage2 else "skipped",
                creation_idempotency_key=idem_key,
                claimed_by_run_id=req.run_id,
            )
        except BusinessConflictError:
            retry_existing = await self._event_service.get_by_idempotency_key(idem_key)
            if retry_existing is None:
                raise
            claimed_retry = {it.relay_id for it in retry_existing.items}
            return MineNextNewEventOutput(
                seed_relay_id=seed_relay_id,
                event_id=retry_existing.event.event_id,
                action="deduplicated_existing",
                claimed_relay_ids=[rid for rid in remaining if rid in claimed_retry],
                remaining_frozen_ids=_exclude_ids(remaining, claimed_retry),
                deduplicated=True,
                stage2_status=retry_existing.event.stage2_status,
            )

        event = commit.event
        stage2_status = event.stage2_status
        if need_stage2 and event.stage2_status == "pending":
            sub = await self._run_stage2_investigator(
                run_id=req.run_id,
                event=event,
                focus_questions=trace.stage2_focus_questions,
                dry_run=False,
                cutoff_at=cutoff_at,
                on_heartbeat=on_heartbeat,
            )
            guidance_created.extend(g for g in sub.guidance_ids_created if g not in guidance_created)
            if sub.submitted:
                event = await self._persist_stage2_submission(event, sub)
                stage2_status = event.stage2_status

        actual_claimed = {it.relay_id for it in commit.items} | merged_set
        return MineNextNewEventOutput(
            seed_relay_id=seed_relay_id,
            event_id=event.event_id,
            action="deduplicated_existing" if commit.deduplicated else "created_open",
            claimed_relay_ids=[rid for rid in remaining if rid in actual_claimed],
            remaining_frozen_ids=_exclude_ids(remaining, actual_claimed),
            deduplicated=commit.deduplicated,
            stage2_status=stage2_status,
            guidance_ids_created=guidance_created,
        )

    async def run_with_global_agent(
        self,
        *,
        run_id: str,
        options: RelayMinerRunOptions,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> RelayMinerRunResult:
        """基于 agent-core AgentRuntime + RegisteredTool 的真实全局调度 Agent 执行路径。"""
        state = GlobalMinerSessionState(run_id=run_id, options=options)
        tools = build_global_miner_tools(
            service=self,
            options=options,
            run_id=run_id,
            state=state,
            on_heartbeat=on_heartbeat,
        )
        prompt = (
            "请按严格顺序完成本轮跨员工交互事件链挖掘：\n"
            "1. 调用 freeze_relay_snapshot 完成 Step 0 冻结。\n"
            "2. 对返回的每一条 staging_event_ids，依次调用 verify_staging_event(event_id) 与 sweep_or_extend_staging_event(event_id)（skip_terminal 除外）。\n"
            "3. 全部遗留事件完毕且非 stage1_only 时，反复调用 mine_next_frozen_event 直至冻结集合清空或达到事件上限。\n"
            "4. 最后调用 finish_task 输出脱敏中文总结。"
        )
        await self._run_ephemeral_agent(
            kind="global-miner",
            role=GLOBAL_MINER_ROLE_PROMPT,
            tools=tools,
            prompt=prompt,
            on_heartbeat=on_heartbeat,
        )
        if state.result is None:
            raise RuntimeError("全局调度 Agent 未执行 freeze_relay_snapshot。")
        pending_staging = [
            eid for eid in state.staging_event_ids if eid not in state.processed_staging_ids
        ]
        if pending_staging:
            raise RuntimeError(
                f"全局调度 Agent 提前收口：尚余 {len(pending_staging)} 条遗留事件未处理。"
            )
        if (
            not options.stage1_only
            and state.remaining_frozen_ids
            and state.new_events_count < options.max_events_per_run
        ):
            raise RuntimeError(
                f"全局调度 Agent 提前收口：尚余 {len(state.remaining_frozen_ids)} 条冻结交互未挖掘且未达事件上限。"
            )
        return state.result

    async def run_local(
        self,
        *,
        run_id: str,
        options: RelayMinerRunOptions,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> RelayMinerRunResult:
        """双模式复用入口：脱离 Temporal 顺序调用同样的 4 组原子方法（与 Workflow 计数规则一致）。"""
        cutoff_iso = (options.cutoff_at_iso or "").strip() or datetime.now(timezone.utc).isoformat()
        snapshot = await self.freeze_snapshot(
            FreezeSnapshotInput(run_id=run_id, cutoff_at_iso=cutoff_iso, options=options)
        )
        remaining = list(snapshot.frozen_relay_ids)
        result = RelayMinerRunResult(
            run_id=run_id,
            cutoff_at_iso=snapshot.cutoff_at_iso,
            dry_run=options.dry_run,
            stage1_only=options.stage1_only,
            initial_frozen_count=len(remaining),
            remaining_frozen_count=len(remaining),
        )

        for event_id in snapshot.staging_event_ids:
            verdict = await self.verify_staging_event(
                VerifyStagingEventInput(
                    run_id=run_id,
                    event_id=event_id,
                    cutoff_at_iso=snapshot.cutoff_at_iso,
                    options=options,
                ),
                on_heartbeat=on_heartbeat,
            )
            result.staging_checked_count += 1
            if verdict.skipped_avatar:
                result.staging_skipped_no_activity_count += 1
            for gid in verdict.guidance_ids_created:
                if gid not in result.guidance_ids_created:
                    result.guidance_ids_created.append(gid)
            if verdict.decision == "skip_terminal":
                continue

            step_out = await self.sweep_or_extend_event(
                SweepOrExtendEventInput(
                    run_id=run_id,
                    event_id=event_id,
                    cutoff_at_iso=snapshot.cutoff_at_iso,
                    decision=verdict,
                    remaining_frozen_ids=remaining,
                    options=options,
                ),
                on_heartbeat=on_heartbeat,
            )
            remaining = list(step_out.remaining_frozen_ids)
            if step_out.action == "archived_done":
                result.archived_done_event_ids.append(event_id)
            elif step_out.action in {"extended", "merged"}:
                result.extended_event_ids.append(event_id)
            if step_out.reopened:
                result.reopened_event_ids.append(event_id)
            if step_out.stage2_updated:
                result.stage2_completed_count += 1
            for gid in step_out.guidance_ids_created:
                if gid not in result.guidance_ids_created:
                    result.guidance_ids_created.append(gid)

        new_events_count = 0
        while not options.stage1_only and remaining and new_events_count < options.max_events_per_run:
            prev_len = len(remaining)
            mine_out = await self.mine_next_new_event(
                MineNextNewEventInput(
                    run_id=run_id,
                    cutoff_at_iso=snapshot.cutoff_at_iso,
                    remaining_frozen_ids=remaining,
                    options=options,
                ),
                on_heartbeat=on_heartbeat,
            )
            remaining = list(mine_out.remaining_frozen_ids)
            if len(remaining) >= prev_len:
                remaining = [rid for rid in remaining if rid != mine_out.seed_relay_id]
                if len(remaining) >= prev_len:
                    break
            for gid in mine_out.guidance_ids_created:
                if gid not in result.guidance_ids_created:
                    result.guidance_ids_created.append(gid)
            if mine_out.stage2_status == "completed":
                result.stage2_completed_count += 1
            if mine_out.deduplicated and mine_out.event_id:
                result.deduplicated_event_ids.append(mine_out.event_id)
                if mine_out.action == "deduplicated_existing":
                    new_events_count += 1
            elif mine_out.action == "merged_into_existing" and mine_out.merged_into_event_id:
                result.merged_event_ids.append(mine_out.merged_into_event_id)
            elif mine_out.action == "dry_run_preview":
                new_events_count += 1
            elif mine_out.event_id:
                result.created_event_ids.append(mine_out.event_id)
                new_events_count += 1

        result.remaining_frozen_count = len(remaining)
        return result
