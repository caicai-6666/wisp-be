"""后台跨员工交互事件链挖掘 Agent 子包（延迟导出以隔离 Temporal 确定性工作流沙箱）。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .contracts import (
    DEFAULT_SCHEDULE_ID,
    FREEZE_SNAPSHOT_ACTIVITY,
    MINE_NEXT_NEW_EVENT_ACTIVITY,
    NON_RETRYABLE_ERROR_TYPES,
    SWEEP_OR_EXTEND_EVENT_ACTIVITY,
    VERIFY_STAGING_EVENT_ACTIVITY,
    WORKFLOW_NAME,
    FreezeSnapshotInput,
    FreezeSnapshotOutput,
    MineNextNewEventInput,
    MineNextNewEventOutput,
    RelayMinerRunOptions,
    RelayMinerRunResult,
    RelayMiningWorkflowInput,
    SweepOrExtendEventInput,
    SweepOrExtendEventOutput,
    VerifyStagingEventInput,
    VerifyStagingEventOutput,
)

if TYPE_CHECKING:
    from .activities import RelayMinerActivities, ensure_relay_miner_schedule
    from .runtime import RelayMinerService, TracerIncompleteError
    from .workflow import RelayMiningWorkflow

__all__ = [
    "DEFAULT_SCHEDULE_ID",
    "FREEZE_SNAPSHOT_ACTIVITY",
    "FreezeSnapshotInput",
    "FreezeSnapshotOutput",
    "MINE_NEXT_NEW_EVENT_ACTIVITY",
    "MineNextNewEventInput",
    "MineNextNewEventOutput",
    "NON_RETRYABLE_ERROR_TYPES",
    "RelayMinerActivities",
    "RelayMinerRunOptions",
    "RelayMinerRunResult",
    "RelayMinerService",
    "RelayMiningWorkflow",
    "RelayMiningWorkflowInput",
    "SWEEP_OR_EXTEND_EVENT_ACTIVITY",
    "SweepOrExtendEventInput",
    "SweepOrExtendEventOutput",
    "TracerIncompleteError",
    "VERIFY_STAGING_EVENT_ACTIVITY",
    "VerifyStagingEventInput",
    "VerifyStagingEventOutput",
    "WORKFLOW_NAME",
    "ensure_relay_miner_schedule",
]


def __getattr__(name: str) -> Any:
    if name in {"RelayMinerService", "TracerIncompleteError"}:
        from . import runtime

        return getattr(runtime, name)
    if name == "RelayMiningWorkflow":
        from .workflow import RelayMiningWorkflow

        return RelayMiningWorkflow
    if name in {"RelayMinerActivities", "ensure_relay_miner_schedule"}:
        from . import activities

        return getattr(activities, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
