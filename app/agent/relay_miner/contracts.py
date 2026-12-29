"""Temporal Workflow 与 Activity 共享的纯标准库轻量数据契约（严禁导入宿主模块或执行 I/O）。"""

from __future__ import annotations

from dataclasses import dataclass, field

WORKFLOW_NAME = "RelayMiningWorkflow"
FREEZE_SNAPSHOT_ACTIVITY = "relay_miner.freeze_snapshot"
VERIFY_STAGING_EVENT_ACTIVITY = "relay_miner.verify_staging_event"
SWEEP_OR_EXTEND_EVENT_ACTIVITY = "relay_miner.sweep_or_extend_event"
MINE_NEXT_NEW_EVENT_ACTIVITY = "relay_miner.mine_next_new_event"
DEFAULT_SCHEDULE_ID = "wisp-relay-miner-schedule"

NON_RETRYABLE_ERROR_TYPES: tuple[str, ...] = (
    "ValueError",
    "TypeError",
    "InvalidInputError",
    "BusinessPolicyError",
    "ValidationError",
)


@dataclass
class RelayMinerRunOptions:
    """单轮挖掘执行参数（均为非密钥小标量，可安全写入 Temporal Workflow 历史）。"""

    fresh_grace_minutes: int = 0
    lookahead_hours: int = 72
    max_events_per_run: int = 10
    max_trace_nodes: int = 20
    max_trace_depth: int = 6
    stage2_enabled: bool = True
    closure_check_cooldown_hours: int = 24
    stage1_only: bool = False
    dry_run: bool = False
    cutoff_at_iso: str | None = None


@dataclass
class RelayMiningWorkflowInput:
    """RelayMiningWorkflow 顶层输入。"""

    run_id: str
    options: RelayMinerRunOptions = field(default_factory=RelayMinerRunOptions)


@dataclass
class FreezeSnapshotInput:
    """检查点 1 输入：冻结未认领交互集合与暂存遗留事件 ID（cutoff_at_iso 由 Workflow 一次锁定防重试漂移）。"""

    run_id: str
    options: RelayMinerRunOptions = field(default_factory=RelayMinerRunOptions)
    cutoff_at_iso: str = ""


@dataclass
class FreezeSnapshotOutput:
    """检查点 1 输出：仅存 ID 与时间戳，后续宕机回放绝不重扫数据库。"""

    run_id: str
    cutoff_at_iso: str
    frozen_relay_ids: list[str] = field(default_factory=list)
    staging_event_ids: list[str] = field(default_factory=list)


@dataclass
class VerifyStagingEventInput:
    """检查点 2 输入：单条遗留事件结案核实。"""

    run_id: str
    event_id: str
    cutoff_at_iso: str
    options: RelayMinerRunOptions = field(default_factory=RelayMinerRunOptions)


@dataclass
class VerifyStagingEventOutput:
    """检查点 2 输出：仅承载安全短结论码、真实问询覆盖员工与最新活动水位（不传自由文本）。"""

    event_id: str
    decision: str
    root_confirmed: bool = False
    leaf_all_clear: bool = False
    reason: str = ""
    initial_status: str = ""
    activity_watermark_iso: str | None = None
    next_check_after_iso: str | None = None
    consulted_employee_ids: list[str] = field(default_factory=list)
    guidance_ids_created: list[str] = field(default_factory=list)
    skipped_avatar: bool = False


@dataclass
class SweepOrExtendEventInput:
    """检查点 3 输入：分支 1A 收尾归档 done 或分支 1B 向下延长旧链。"""

    run_id: str
    event_id: str
    cutoff_at_iso: str
    decision: VerifyStagingEventOutput
    remaining_frozen_ids: list[str] = field(default_factory=list)
    options: RelayMinerRunOptions = field(default_factory=RelayMinerRunOptions)


@dataclass
class SweepOrExtendEventOutput:
    """检查点 3 输出：更新后的剩余冻结 ID 与归档/续接摘要。"""

    event_id: str
    action: str
    final_status: str
    claimed_relay_ids: list[str] = field(default_factory=list)
    remaining_frozen_ids: list[str] = field(default_factory=list)
    merged_into_event_id: str | None = None
    reopened: bool = False
    stage2_updated: bool = False
    guidance_ids_created: list[str] = field(default_factory=list)


@dataclass
class MineNextNewEventInput:
    """检查点 4 输入：从剩余冻结集合队头剥洋葱挖掘一条新链。"""

    run_id: str
    cutoff_at_iso: str
    remaining_frozen_ids: list[str] = field(default_factory=list)
    options: RelayMinerRunOptions = field(default_factory=RelayMinerRunOptions)


@dataclass
class MineNextNewEventOutput:
    """检查点 4 输出：新建/合并/去重结果与剔除后的剩余冻结 ID。"""

    seed_relay_id: str
    event_id: str | None
    action: str
    claimed_relay_ids: list[str] = field(default_factory=list)
    remaining_frozen_ids: list[str] = field(default_factory=list)
    deduplicated: bool = False
    merged_into_event_id: str | None = None
    stage2_status: str = "skipped"
    guidance_ids_created: list[str] = field(default_factory=list)


@dataclass
class RelayMinerRunResult:
    """单轮挖掘汇总结果（仅包含统计计数、ID 与短状态）。"""

    run_id: str
    cutoff_at_iso: str
    dry_run: bool = False
    stage1_only: bool = False
    initial_frozen_count: int = 0
    remaining_frozen_count: int = 0
    staging_checked_count: int = 0
    staging_skipped_no_activity_count: int = 0
    archived_done_event_ids: list[str] = field(default_factory=list)
    extended_event_ids: list[str] = field(default_factory=list)
    reopened_event_ids: list[str] = field(default_factory=list)
    created_event_ids: list[str] = field(default_factory=list)
    merged_event_ids: list[str] = field(default_factory=list)
    deduplicated_event_ids: list[str] = field(default_factory=list)
    guidance_ids_created: list[str] = field(default_factory=list)
    stage2_completed_count: int = 0
