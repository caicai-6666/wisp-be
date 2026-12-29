"""Temporal 4 个幂等 Activity 封装与 OverlapPolicy.SKIP Schedule 幂等注册。"""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
    ScheduleState,
    ScheduleUpdate,
    ScheduleUpdateInput,
)

from app.config import Settings

from .contracts import (
    DEFAULT_SCHEDULE_ID,
    FREEZE_SNAPSHOT_ACTIVITY,
    FreezeSnapshotInput,
    FreezeSnapshotOutput,
    MINE_NEXT_NEW_EVENT_ACTIVITY,
    MineNextNewEventInput,
    MineNextNewEventOutput,
    NON_RETRYABLE_ERROR_TYPES,
    RelayMinerRunOptions,
    RelayMiningWorkflowInput,
    SWEEP_OR_EXTEND_EVENT_ACTIVITY,
    SweepOrExtendEventInput,
    SweepOrExtendEventOutput,
    VERIFY_STAGING_EVENT_ACTIVITY,
    VerifyStagingEventInput,
    VerifyStagingEventOutput,
    WORKFLOW_NAME,
)

if TYPE_CHECKING:
    from .runtime import RelayMinerService


def _safe_heartbeat(stage: str) -> None:
    if activity.in_activity():
        activity.heartbeat(stage)


async def _run_redacted_activity(coro: Any) -> Any:
    """捕获 Activity 异常并改抛脱敏 ApplicationError，严禁敏感原始文本透传至 Temporal 历史。"""
    try:
        return await coro
    except ApplicationError as exc:
        err_type = exc.type or "ApplicationError"
        raise ApplicationError(
            f"{err_type}: activity_failed",
            type=err_type,
            non_retryable=bool(exc.non_retryable) or err_type in NON_RETRYABLE_ERROR_TYPES,
        ) from None
    except Exception as exc:
        err_type = type(exc).__name__
        raise ApplicationError(
            f"{err_type}: activity_failed",
            type=err_type,
            non_retryable=err_type in NON_RETRYABLE_ERROR_TYPES,
        ) from None


class RelayMinerActivities:
    """将 4 个幂等挖掘原子步骤包装为 Temporal Activity（含持续保活 Heartbeat 与异常脱敏）。"""

    def __init__(self, service: "RelayMinerService") -> None:
        self._service = service

    @activity.defn(name=FREEZE_SNAPSHOT_ACTIVITY)
    async def freeze_snapshot_activity(self, req: FreezeSnapshotInput) -> FreezeSnapshotOutput:
        _safe_heartbeat("freeze:start")
        return await _run_redacted_activity(self._service.freeze_snapshot(req))

    @activity.defn(name=VERIFY_STAGING_EVENT_ACTIVITY)
    async def verify_staging_event_activity(self, req: VerifyStagingEventInput) -> VerifyStagingEventOutput:
        _safe_heartbeat(f"verify:start:{req.event_id}")
        return await _run_redacted_activity(
            self._service.verify_staging_event(req, on_heartbeat=_safe_heartbeat)
        )

    @activity.defn(name=SWEEP_OR_EXTEND_EVENT_ACTIVITY)
    async def sweep_or_extend_event_activity(self, req: SweepOrExtendEventInput) -> SweepOrExtendEventOutput:
        _safe_heartbeat(f"sweep_extend:start:{req.event_id}")
        return await _run_redacted_activity(
            self._service.sweep_or_extend_event(req, on_heartbeat=_safe_heartbeat)
        )

    @activity.defn(name=MINE_NEXT_NEW_EVENT_ACTIVITY)
    async def mine_next_new_event_activity(self, req: MineNextNewEventInput) -> MineNextNewEventOutput:
        _safe_heartbeat("mine_next:start")
        return await _run_redacted_activity(
            self._service.mine_next_new_event(req, on_heartbeat=_safe_heartbeat)
        )

    def all_activities(self) -> list[Callable[..., Any]]:
        return [
            self.freeze_snapshot_activity,
            self.verify_staging_event_activity,
            self.sweep_or_extend_event_activity,
            self.mine_next_new_event_activity,
        ]


def build_default_run_options(settings: Settings) -> RelayMinerRunOptions:
    """从 Settings.relay_miner 构造默认单轮执行选项。"""
    rm = settings.relay_miner
    return RelayMinerRunOptions(
        fresh_grace_minutes=rm.fresh_grace_minutes,
        lookahead_hours=rm.lookahead_hours,
        max_events_per_run=rm.max_events_per_run,
        max_trace_nodes=rm.max_trace_nodes,
        max_trace_depth=rm.max_trace_depth,
        stage2_enabled=rm.stage2_enabled,
        closure_check_cooldown_hours=rm.closure_check_cooldown_hours,
    )


def _build_schedule(settings: Settings, *, paused: bool | None = None) -> Schedule:
    rm = settings.relay_miner
    effective_paused = (not rm.enabled) if paused is None else bool(paused)
    return Schedule(
        action=ScheduleActionStartWorkflow(
            WORKFLOW_NAME,
            RelayMiningWorkflowInput(run_id="", options=build_default_run_options(settings)),
            id="wisp-relay-miner",
            task_queue=settings.temporal.task_queue,
        ),
        spec=ScheduleSpec(
            intervals=[ScheduleIntervalSpec(every=timedelta(seconds=rm.interval_seconds))],
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
        state=ScheduleState(
            paused=effective_paused,
            note="灵犀后台跨员工交互事件链挖掘定时调度（OverlapPolicy.SKIP）。",
        ),
    )


async def ensure_relay_miner_schedule(
    client: Client,
    *,
    settings: Settings,
    schedule_id: str = DEFAULT_SCHEDULE_ID,
    paused: bool | None = None,
) -> tuple[str, str]:
    """幂等创建或更新 relay_miner 定时 Schedule（强制 OverlapPolicy.SKIP 防并发重叠）。"""
    desired = _build_schedule(settings, paused=paused)
    try:
        await client.create_schedule(schedule_id, desired)
        return schedule_id, "created"
    except ScheduleAlreadyRunningError:
        handle = client.get_schedule_handle(schedule_id)

        async def _updater(_input: ScheduleUpdateInput) -> ScheduleUpdate:
            return ScheduleUpdate(schedule=desired)

        await handle.update(_updater)
        return schedule_id, "updated"
