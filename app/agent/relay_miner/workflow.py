"""Temporal 确定性 RelayMiningWorkflow（4 检查点状态机；严禁导入宿主 I/O 模块或调用系统时钟）。"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from .contracts import (
    FREEZE_SNAPSHOT_ACTIVITY,
    FreezeSnapshotInput,
    FreezeSnapshotOutput,
    MINE_NEXT_NEW_EVENT_ACTIVITY,
    MineNextNewEventInput,
    MineNextNewEventOutput,
    NON_RETRYABLE_ERROR_TYPES,
    RelayMinerRunResult,
    RelayMiningWorkflowInput,
    SWEEP_OR_EXTEND_EVENT_ACTIVITY,
    SweepOrExtendEventInput,
    SweepOrExtendEventOutput,
    VERIFY_STAGING_EVENT_ACTIVITY,
    VerifyStagingEventInput,
    VerifyStagingEventOutput,
    WORKFLOW_NAME,
)

_DEFAULT_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=2),
    maximum_attempts=5,
    non_retryable_error_types=list(NON_RETRYABLE_ERROR_TYPES),
)

_SHORT_ACTIVITY_TIMEOUT = timedelta(minutes=2)
_LLM_ACTIVITY_TIMEOUT = timedelta(minutes=15)
_LLM_HEARTBEAT_TIMEOUT = timedelta(minutes=3)


@workflow.defn(name=WORKFLOW_NAME)
class RelayMiningWorkflow:
    """后台跨员工交互事件链挖掘持久化状态机（Step 0 → Step 1 → Step 2）。"""

    @workflow.run
    async def run(self, req: RelayMiningWorkflowInput) -> RelayMinerRunResult:
        effective_run_id = req.run_id.strip() or workflow.info().workflow_id
        effective_cutoff_iso = (req.options.cutoff_at_iso or "").strip() or workflow.now().isoformat()

        # 检查点 1：冻结并持久化 S_frozen 与暂存遗留事件列表（cutoff 由 Workflow 确定性锁定，重试绝不漂移）。
        snapshot = await workflow.execute_activity(
            FREEZE_SNAPSHOT_ACTIVITY,
            FreezeSnapshotInput(
                run_id=effective_run_id,
                cutoff_at_iso=effective_cutoff_iso,
                options=req.options,
            ),
            result_type=FreezeSnapshotOutput,
            start_to_close_timeout=_SHORT_ACTIVITY_TIMEOUT,
            retry_policy=_DEFAULT_RETRY,
        )

        remaining: list[str] = list(snapshot.frozen_relay_ids)
        result = RelayMinerRunResult(
            run_id=effective_run_id,
            cutoff_at_iso=snapshot.cutoff_at_iso,
            dry_run=req.options.dry_run,
            stage1_only=req.options.stage1_only,
            initial_frozen_count=len(remaining),
            remaining_frozen_count=len(remaining),
        )

        # Step 1：每条暂存遗留链拆为 2 个独立检查点（核实 → 收尾归档或向下延长）。
        for event_id in snapshot.staging_event_ids:
            verdict = await workflow.execute_activity(
                VERIFY_STAGING_EVENT_ACTIVITY,
                VerifyStagingEventInput(
                    run_id=effective_run_id,
                    event_id=event_id,
                    cutoff_at_iso=snapshot.cutoff_at_iso,
                    options=req.options,
                ),
                result_type=VerifyStagingEventOutput,
                start_to_close_timeout=_LLM_ACTIVITY_TIMEOUT,
                heartbeat_timeout=_LLM_HEARTBEAT_TIMEOUT,
                retry_policy=_DEFAULT_RETRY,
            )
            result.staging_checked_count += 1
            if verdict.skipped_avatar:
                result.staging_skipped_no_activity_count += 1
            for gid in verdict.guidance_ids_created:
                if gid not in result.guidance_ids_created:
                    result.guidance_ids_created.append(gid)
            if verdict.decision == "skip_terminal":
                continue

            step_out = await workflow.execute_activity(
                SWEEP_OR_EXTEND_EVENT_ACTIVITY,
                SweepOrExtendEventInput(
                    run_id=effective_run_id,
                    event_id=event_id,
                    cutoff_at_iso=snapshot.cutoff_at_iso,
                    decision=verdict,
                    remaining_frozen_ids=remaining,
                    options=req.options,
                ),
                result_type=SweepOrExtendEventOutput,
                start_to_close_timeout=_LLM_ACTIVITY_TIMEOUT,
                heartbeat_timeout=_LLM_HEARTBEAT_TIMEOUT,
                retry_policy=_DEFAULT_RETRY,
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

        # Step 2：剥洋葱挖掘全新事件链，每完成 1 条持久化 1 个检查点。
        new_events_count = 0
        while not req.options.stage1_only and remaining and new_events_count < req.options.max_events_per_run:
            prev_len = len(remaining)
            mine_out = await workflow.execute_activity(
                MINE_NEXT_NEW_EVENT_ACTIVITY,
                MineNextNewEventInput(
                    run_id=effective_run_id,
                    cutoff_at_iso=snapshot.cutoff_at_iso,
                    remaining_frozen_ids=remaining,
                    options=req.options,
                ),
                result_type=MineNextNewEventOutput,
                start_to_close_timeout=_LLM_ACTIVITY_TIMEOUT,
                heartbeat_timeout=_LLM_HEARTBEAT_TIMEOUT,
                retry_policy=_DEFAULT_RETRY,
            )
            remaining = list(mine_out.remaining_frozen_ids)
            if len(remaining) >= prev_len:
                # 防护性确保任何异常返回都不会导致 Workflow 无限空转。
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
