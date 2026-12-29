"""全局挖掘调度工具组（服务端状态机强制顺序、可执行 FEEDBACK 展示与不可伪造决策/冻结集合）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from pydantic import BaseModel, ConfigDict, Field

from app.tool.common import (
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    render_error_feedback,
    tool_description_from_model,
    with_feedback,
)

from ..contracts import (
    FreezeSnapshotInput,
    MineNextNewEventInput,
    RelayMinerRunOptions,
    RelayMinerRunResult,
    SweepOrExtendEventInput,
    VerifyStagingEventInput,
    VerifyStagingEventOutput,
)

if TYPE_CHECKING:
    from ..runtime import RelayMinerService


@dataclass
class GlobalMinerSessionState:
    """宿主侧权威调度状态：模型只能按序触发动作，绝不能伪造冻结集或核实裁定。"""

    run_id: str
    options: RelayMinerRunOptions
    cutoff_at_iso: str = ""
    frozen: bool = False
    staging_event_ids: list[str] = field(default_factory=list)
    remaining_frozen_ids: list[str] = field(default_factory=list)
    verified_decisions: dict[str, VerifyStagingEventOutput] = field(default_factory=dict)
    processed_staging_ids: set[str] = field(default_factory=set)
    new_events_count: int = 0
    result: RelayMinerRunResult | None = None


class FreezeRelaySnapshotArguments(BaseModel):
    """当你需要启动本轮跨员工事件链挖掘并锁定待处理范围时，使用这个工具。返回截止时间、冻结未认领交互数、遗留事件 ID 清单与下一步指引；有遗留事件先逐条调 verify_staging_event 再收尾，否则调 mine_next_frozen_event 或 finish_task。每轮仅可冻结一次，失败勿跳过。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)


class VerifyStagingEventArguments(BaseModel):
    """当你需要核实一条待处理遗留事件是否已闭环时，使用这个工具。探测新动态并按需问询根/叶分身，返回核实结论与下一步指引；成功后立刻对同一 event_id 调 sweep_or_extend_staging_event（skip_terminal 终态除外）。仅限清单内未核实 ID，失败勿猜测。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    event_id: str = Field(
        min_length=36,
        max_length=36,
        description="待核实遗留事件 36 位 UUID v4，取自 freeze_relay_snapshot 返回的清单。",
    )


class SweepOrExtendStagingEventArguments(BaseModel):
    """当你需要对已完成核实的遗留事件执行收尾归档或向下延长时，使用这个工具。返回执行动作、最终状态、认领数、剩余冻结数、待处理遗留队列与下一步指引；随后继续下一条 verify_staging_event、调 mine_next_frozen_event 或调 finish_task。须先核实且不可重复收尾，失败勿声称已归档。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    event_id: str = Field(
        min_length=36,
        max_length=36,
        description="已通过 verify_staging_event 核实的遗留事件 36 位 UUID v4。",
    )


class MineNextFrozenEventArguments(BaseModel):
    """当你需要挖掘一条新的跨员工事件链（全部遗留事件已处理完毕且仍有剩余交互与配额）时，使用这个工具。返回种子 ID、事件 ID、执行动作、剩余冻结数、配额与下一步指引；按指引继续调 mine_next_frozen_event 或调 finish_task。未处理完遗留事件、无配额或已清空时会被拒绝。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)


# 兼容外部可能引用的旧类名别名。
EmptyActionArguments = FreezeRelaySnapshotArguments
EventIdOnlyArguments = VerifyStagingEventArguments


def _format_next_step_hint(pending_staging: list[str], remaining_count: int, new_count: int, max_events: int, stage1_only: bool) -> str:
    if pending_staging:
        return f"下一步：请先调用 verify_staging_event(event_id=\"{pending_staging[0]}\") 处理待核实遗留事件（尚余 {len(pending_staging)} 条）。"
    if stage1_only:
        return "下一步：当前为 stage1_only 模式，全部遗留事件已处理完毕，请调用 finish_task 收口。"
    if remaining_count <= 0:
        return "下一步：剩余冻结集合已清空，请调用 finish_task 收口。"
    if new_count >= max_events:
        return f"下一步：已达本轮新建事件上限（{new_count}/{max_events}），请调用 finish_task 收口。"
    return f"下一步：请调用 mine_next_frozen_event 挖掘新事件（剩余冻结 {remaining_count} 条，配额 {new_count}/{max_events}）。"


def _render_freeze_feedback(_args: FreezeRelaySnapshotArguments, execution: ToolExecution, _ctx: object) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("冻结交互快照", execution)
    data = execution.result.tool_result
    staging_ids: list[str] = list(data.get("staging_event_ids") or [])
    lines = [
        "### Step 0 冻结交互快照已完成",
        f"- cutoff_at_iso：{data.get('cutoff_at_iso')}",
        f"- 冻结未认领交互数：{data.get('frozen_count')}",
        f"- 待处理遗留事件数：{len(staging_ids)}",
        f"- 运行策略：stage1_only={data.get('stage1_only')} | max_events_per_run={data.get('max_events_per_run')}",
    ]
    if staging_ids:
        lines.append("- staging_event_ids（须逐条先 verify 再 sweep_or_extend）：")
        for idx, eid in enumerate(staging_ids, 1):
            lines.append(f"  {idx}. {eid}")
    else:
        lines.append("- staging_event_ids：无待处理遗留事件。")
    lines.append(f"- {data.get('next_step_hint')}")
    return with_feedback(execution, "\n".join(lines))


def _render_verify_feedback(_args: VerifyStagingEventArguments, execution: ToolExecution, _ctx: object) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("核实遗留事件", execution)
    data = execution.result.tool_result
    eid = data.get("event_id")
    decision = data.get("decision")
    lines = [
        "### Step 1a 核实遗留事件已完成",
        f"- event_id：{eid}",
        f"- 核实结论：{decision}（root_confirmed={data.get('root_confirmed')}，leaf_all_clear={data.get('leaf_all_clear')}，skipped_avatar={data.get('skipped_avatar')}）",
        f"- {data.get('next_step_hint')}",
    ]
    return with_feedback(execution, "\n".join(lines))


def _render_sweep_feedback(_args: SweepOrExtendStagingEventArguments, execution: ToolExecution, _ctx: object) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("收尾归档或延长遗留事件", execution)
    data = execution.result.tool_result
    pending: list[str] = list(data.get("pending_staging_ids") or [])
    lines = [
        "### Step 1b 收尾归档或延长遗留事件已完成",
        f"- event_id：{data.get('event_id')} | action={data.get('action')} | final_status={data.get('final_status')}",
        f"- 本次认领交互：{data.get('claimed_count')} 条 | 剩余冻结：{data.get('remaining_count')} 条",
        f"- 剩余待处理遗留事件（{len(pending)} 条）：{', '.join(pending) if pending else '无'}",
        f"- {data.get('next_step_hint')}",
    ]
    return with_feedback(execution, "\n".join(lines))


def _render_mine_feedback(_args: MineNextFrozenEventArguments, execution: ToolExecution, _ctx: object) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("挖掘新事件链", execution)
    data = execution.result.tool_result
    lines = [
        "### Step 2 挖掘新事件链已完成",
        f"- seed_relay_id：{data.get('seed_relay_id')} | event_id={data.get('event_id') or '无'} | action={data.get('action')}",
        f"- 剩余冻结：{data.get('remaining_count')} 条 | 新建事件配额：{data.get('new_events_count')}/{data.get('max_events_per_run')}",
        f"- {data.get('next_step_hint')}",
    ]
    return with_feedback(execution, "\n".join(lines))


def build_global_miner_tools(
    *,
    service: "RelayMinerService",
    options: RelayMinerRunOptions,
    run_id: str = "global-miner-run",
    state: GlobalMinerSessionState | None = None,
    on_heartbeat: Callable[[str], None] | None = None,
) -> tuple[RegisteredTool, ...]:
    """构建不可伪造决策与冻结范围且反馈清晰可执行的 4 个全局调度工具。"""
    session_state = state if state is not None else GlobalMinerSessionState(run_id=run_id, options=options)

    def _pending_staging() -> list[str]:
        return [eid for eid in session_state.staging_event_ids if eid not in session_state.processed_staging_ids]

    async def exec_freeze(_arguments: FreezeRelaySnapshotArguments) -> ToolExecution:
        try:
            if session_state.frozen:
                raise ValueError("本轮交互快照已冻结，严禁重复冻结。")
            out = await service.freeze_snapshot(
                FreezeSnapshotInput(
                    run_id=session_state.run_id,
                    options=session_state.options,
                    cutoff_at_iso=session_state.options.cutoff_at_iso or "",
                )
            )
            session_state.frozen = True
            session_state.cutoff_at_iso = out.cutoff_at_iso
            session_state.staging_event_ids = list(out.staging_event_ids)
            session_state.remaining_frozen_ids = list(out.frozen_relay_ids)
            session_state.result = RelayMinerRunResult(
                run_id=session_state.run_id,
                cutoff_at_iso=out.cutoff_at_iso,
                dry_run=session_state.options.dry_run,
                stage1_only=session_state.options.stage1_only,
                initial_frozen_count=len(out.frozen_relay_ids),
                remaining_frozen_count=len(out.frozen_relay_ids),
            )
            hint = _format_next_step_hint(
                list(out.staging_event_ids),
                len(out.frozen_relay_ids),
                0,
                session_state.options.max_events_per_run,
                session_state.options.stage1_only,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "cutoff_at_iso": out.cutoff_at_iso,
                        "frozen_count": len(out.frozen_relay_ids),
                        "staging_count": len(out.staging_event_ids),
                        "staging_event_ids": list(out.staging_event_ids),
                        "stage1_only": session_state.options.stage1_only,
                        "max_events_per_run": session_state.options.max_events_per_run,
                        "next_step_hint": hint,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_verify(arguments: VerifyStagingEventArguments) -> ToolExecution:
        try:
            if not session_state.frozen or session_state.result is None:
                raise ValueError("请先调用 freeze_relay_snapshot 完成 Step 0 冻结。")
            eid = arguments.event_id.strip()
            if eid not in session_state.staging_event_ids:
                raise ValueError("目标 event_id 不在当前冻结的暂存遗留事件列表内。")
            if eid in session_state.processed_staging_ids:
                raise ValueError("该遗留事件已完成处理，请勿重复核实。")
            if eid in session_state.verified_decisions:
                raise ValueError("该遗留事件已完成核实，请直接调用 sweep_or_extend_staging_event。")
            out = await service.verify_staging_event(
                VerifyStagingEventInput(
                    run_id=session_state.run_id,
                    event_id=eid,
                    cutoff_at_iso=session_state.cutoff_at_iso,
                    options=session_state.options,
                ),
                on_heartbeat=on_heartbeat,
            )
            session_state.verified_decisions[eid] = out
            session_state.result.staging_checked_count += 1
            if out.skipped_avatar:
                session_state.result.staging_skipped_no_activity_count += 1
            for gid in out.guidance_ids_created:
                if gid not in session_state.result.guidance_ids_created:
                    session_state.result.guidance_ids_created.append(gid)
            if out.decision == "skip_terminal":
                session_state.processed_staging_ids.add(eid)
                hint = _format_next_step_hint(
                    _pending_staging(),
                    len(session_state.remaining_frozen_ids),
                    session_state.new_events_count,
                    session_state.options.max_events_per_run,
                    session_state.options.stage1_only,
                )
            else:
                hint = f"下一步：请立即调用 sweep_or_extend_staging_event(event_id=\"{eid}\") 执行收尾归档或向下延长。"
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "event_id": out.event_id,
                        "decision": out.decision,
                        "root_confirmed": out.root_confirmed,
                        "leaf_all_clear": out.leaf_all_clear,
                        "skipped_avatar": out.skipped_avatar,
                        "next_step_hint": hint,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_sweep(arguments: SweepOrExtendStagingEventArguments) -> ToolExecution:
        try:
            if not session_state.frozen or session_state.result is None:
                raise ValueError("请先调用 freeze_relay_snapshot 完成 Step 0 冻结。")
            eid = arguments.event_id.strip()
            if eid not in session_state.staging_event_ids:
                raise ValueError("目标 event_id 不在当前冻结的暂存遗留事件列表内。")
            if eid in session_state.processed_staging_ids:
                raise ValueError("该遗留事件已完成收尾或延长。")
            verdict = session_state.verified_decisions.get(eid)
            if verdict is None:
                raise ValueError("请先调用 verify_staging_event 完成该事件的核实，禁止跳过核实。")
            out = await service.sweep_or_extend_event(
                SweepOrExtendEventInput(
                    run_id=session_state.run_id,
                    event_id=eid,
                    cutoff_at_iso=session_state.cutoff_at_iso,
                    decision=verdict,
                    remaining_frozen_ids=list(session_state.remaining_frozen_ids),
                    options=session_state.options,
                ),
                on_heartbeat=on_heartbeat,
            )
            session_state.remaining_frozen_ids = list(out.remaining_frozen_ids)
            session_state.processed_staging_ids.add(eid)
            res = session_state.result
            res.remaining_frozen_count = len(session_state.remaining_frozen_ids)
            if out.action == "archived_done":
                res.archived_done_event_ids.append(eid)
            elif out.action in {"extended", "merged"}:
                res.extended_event_ids.append(eid)
            if out.reopened:
                res.reopened_event_ids.append(eid)
            if out.stage2_updated:
                res.stage2_completed_count += 1
            for gid in out.guidance_ids_created:
                if gid not in res.guidance_ids_created:
                    res.guidance_ids_created.append(gid)
            pending = _pending_staging()
            hint = _format_next_step_hint(
                pending,
                len(session_state.remaining_frozen_ids),
                session_state.new_events_count,
                session_state.options.max_events_per_run,
                session_state.options.stage1_only,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "event_id": out.event_id,
                        "action": out.action,
                        "final_status": out.final_status,
                        "claimed_count": len(out.claimed_relay_ids),
                        "remaining_count": len(out.remaining_frozen_ids),
                        "pending_staging_ids": pending,
                        "next_step_hint": hint,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_mine_next(_arguments: MineNextFrozenEventArguments) -> ToolExecution:
        try:
            if not session_state.frozen or session_state.result is None:
                raise ValueError("请先调用 freeze_relay_snapshot 完成 Step 0 冻结。")
            pending = _pending_staging()
            if pending:
                raise ValueError(
                    f"必须先完成全部 Step 1 遗留事件处理（尚余 {len(pending)} 条：{', '.join(pending)}），严禁提前进入 Step 2。"
                )
            if session_state.options.stage1_only:
                raise ValueError("当前为 stage1_only 模式，禁止执行 Step 2。")
            if not session_state.remaining_frozen_ids:
                raise ValueError("剩余冻结集合已清空，请调用 finish_task 收口。")
            if session_state.new_events_count >= session_state.options.max_events_per_run:
                raise ValueError("已达到本轮新建事件上限，请调用 finish_task 收口。")
            prev_len = len(session_state.remaining_frozen_ids)
            out = await service.mine_next_new_event(
                MineNextNewEventInput(
                    run_id=session_state.run_id,
                    cutoff_at_iso=session_state.cutoff_at_iso,
                    remaining_frozen_ids=list(session_state.remaining_frozen_ids),
                    options=session_state.options,
                ),
                on_heartbeat=on_heartbeat,
            )
            next_remaining = list(out.remaining_frozen_ids)
            if len(next_remaining) >= prev_len:
                next_remaining = [rid for rid in next_remaining if rid != out.seed_relay_id]
            session_state.remaining_frozen_ids = next_remaining
            res = session_state.result
            res.remaining_frozen_count = len(next_remaining)
            for gid in out.guidance_ids_created:
                if gid not in res.guidance_ids_created:
                    res.guidance_ids_created.append(gid)
            if out.stage2_status == "completed":
                res.stage2_completed_count += 1
            if out.deduplicated and out.event_id:
                res.deduplicated_event_ids.append(out.event_id)
                if out.action == "deduplicated_existing":
                    session_state.new_events_count += 1
            elif out.action == "merged_into_existing" and out.merged_into_event_id:
                res.merged_event_ids.append(out.merged_into_event_id)
            elif out.action == "dry_run_preview":
                session_state.new_events_count += 1
            elif out.event_id:
                res.created_event_ids.append(out.event_id)
                session_state.new_events_count += 1
            hint = _format_next_step_hint(
                [],
                len(next_remaining),
                session_state.new_events_count,
                session_state.options.max_events_per_run,
                session_state.options.stage1_only,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "seed_relay_id": out.seed_relay_id,
                        "event_id": out.event_id or "",
                        "action": out.action,
                        "remaining_count": len(next_remaining),
                        "new_events_count": session_state.new_events_count,
                        "max_events_per_run": session_state.options.max_events_per_run,
                        "next_step_hint": hint,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    return (
        RegisteredTool(
            name="freeze_relay_snapshot",
            description=tool_description_from_model(FreezeRelaySnapshotArguments),
            arguments_model=FreezeRelaySnapshotArguments,
            handler=keep_workspace,
            executor=exec_freeze,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_freeze_feedback),),
        ),
        RegisteredTool(
            name="verify_staging_event",
            description=tool_description_from_model(VerifyStagingEventArguments),
            arguments_model=VerifyStagingEventArguments,
            handler=keep_workspace,
            executor=exec_verify,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_verify_feedback),),
        ),
        RegisteredTool(
            name="sweep_or_extend_staging_event",
            description=tool_description_from_model(SweepOrExtendStagingEventArguments),
            arguments_model=SweepOrExtendStagingEventArguments,
            handler=keep_workspace,
            executor=exec_sweep,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_sweep_feedback),),
        ),
        RegisteredTool(
            name="mine_next_frozen_event",
            description=tool_description_from_model(MineNextFrozenEventArguments),
            arguments_model=MineNextFrozenEventArguments,
            handler=keep_workspace,
            executor=exec_mine_next,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_mine_feedback),),
        ),
    )
