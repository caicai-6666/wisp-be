"""员工检索子 Agent 执行器：复用共享 AgentRuntime 创建临时无状态会话（零自研工具循环）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import datetime

from agent_core import AgentRuntime, InboxPolicy, PromptOptions, RegisteredTool, TreeAgent

from app.model import new_uuid_v4

from .models import (
    EmployeeFinderSubmission,
    EmployeeSearchBackend,
    EmployeeSearchSettings,
    EmployeeSearchViewMode,
)
from .pool import EmployeeCandidatePool
from .prompts import EMPLOYEE_FINDER_ROLE_PROMPT
from .sub_tools import build_employee_finder_sub_tools

HeartbeatFn = Callable[[str], None]
ExtraScopeToolsFactory = Callable[[EmployeeCandidatePool], Sequence[RegisteredTool]]
DISABLED_FINDER_INBOX_POLICY = InboxPolicy(enabled=False, max_interrupts=0)


@asynccontextmanager
async def _heartbeat_keepalive(
    on_heartbeat: HeartbeatFn | None,
    stage: str,
    *,
    interval_seconds: float = 15.0,
) -> AsyncIterator[None]:
    """在长耗时子 Agent 检索期间按周期发出心跳（零依赖 relay_miner）。"""
    if on_heartbeat is None or interval_seconds <= 0:
        yield
        return
    stop_event = asyncio.Event()
    seq = 0

    async def _loop() -> None:
        nonlocal seq
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
                return
            except asyncio.TimeoutError:
                seq += 1
                with suppress(Exception):
                    on_heartbeat(f"{stage}:wait:{seq}")

    task = asyncio.create_task(_loop())
    try:
        yield
    finally:
        stop_event.set()
        task.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await task


@dataclass(frozen=True)
class EmployeeFinderOutcome:
    """子 Agent 检索收口结果（仍须经外层权威回读二次过滤）。"""

    employee_ids: tuple[str, ...]
    match_reasons: dict[str, str]
    explanation: str
    submitted: bool


class EmployeeFinderRunner:
    """延迟解析共享 AgentRuntime 的可复用员工检索子 Agent 运行器。"""

    def __init__(
        self,
        *,
        backend: EmployeeSearchBackend,
        runtime_getter: Callable[[], AgentRuntime],
        settings: EmployeeSearchSettings | None = None,
        extra_scope_tools_factory: ExtraScopeToolsFactory | None = None,
    ) -> None:
        # 仅保存惰性获取器，避免仅做 Schema 校验时急切解析运行时报错。
        self._backend = backend
        self._runtime_getter = runtime_getter
        self._settings = settings or EmployeeSearchSettings()
        self._extra_scope_tools_factory = extra_scope_tools_factory

    @property
    def backend(self) -> EmployeeSearchBackend:
        return self._backend

    @property
    def settings(self) -> EmployeeSearchSettings:
        return self._settings

    async def run(
        self,
        *,
        query_description: str,
        view_mode: EmployeeSearchViewMode,
        initial_allowed_ids: Sequence[str] | set[str] | frozenset[str],
        include_inactive: bool,
        exclude_employee_id: str | None = None,
        owner_employee_id: str | None = None,
        default_anchor_employee_id: str | None = None,
        cutoff_at: datetime | None = None,
        on_heartbeat: HeartbeatFn | None = None,
    ) -> EmployeeFinderOutcome:
        """在给定初始白名单内运行一次无状态临时子 Agent 并保证 finally 关闭会话与工作集。"""
        pool = EmployeeCandidatePool(
            initial_allowed_ids,
            capacity=self._settings.inner_pool_capacity,
        )
        if not pool.initial_allowed_ids:
            pool.close()
            return EmployeeFinderOutcome(
                employee_ids=(),
                match_reasons={},
                explanation="当前范围内无可检索员工。",
                submitted=True,
            )

        submission = EmployeeFinderSubmission()
        extra_tools = (
            tuple(self._extra_scope_tools_factory(pool))
            if self._extra_scope_tools_factory is not None
            else ()
        )
        sub_tools = build_employee_finder_sub_tools(
            backend=self._backend,
            pool=pool,
            submission=submission,
            view_mode=view_mode,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            owner_employee_id=owner_employee_id,
            default_anchor_employee_id=default_anchor_employee_id,
            cutoff_at=cutoff_at,
            extra_scope_tools=extra_tools,
        )
        scope_note = (
            "仅包含在职同事（不含当前主人）。"
            if view_mode == "foreground_colleague"
            else ("含历史离职/停用人员。" if include_inactive else "仅包含在职员工。")
        )
        prompt = (
            f"请根据以下描述在当前允许范围（共 {len(pool.initial_allowed_ids)} 人，{scope_note}）内检索匹配员工：\n"
            f"{query_description.strip()}\n"
            "完成后先调用 submit_employee_search 提交候选集，再调用 finish_task 收口。"
        )
        runtime = self._runtime_getter()
        if on_heartbeat is not None:
            on_heartbeat("employee_finder:open")
        agent: TreeAgent | None = None
        try:
            agent = await runtime.create(
                tree_id=f"emp-finder-{new_uuid_v4()}",
                role=EMPLOYEE_FINDER_ROLE_PROMPT,
                tools=sub_tools,
                persist_new_nodes=False,
                execution_mode="queue",
                prompt_options=PromptOptions(workspace=False),
                dynamic_context_provider=None,
                auto_index_memory=False,
                inbox_policy=DISABLED_FINDER_INBOX_POLICY,
            )
            task = await agent.generate(prompt, source="business", preview=False)
            async with _heartbeat_keepalive(
                on_heartbeat,
                "employee_finder",
                interval_seconds=self._settings.heartbeat_interval_seconds,
            ):
                await task.result()
            if on_heartbeat is not None:
                on_heartbeat("employee_finder:done")
        finally:
            if agent is not None:
                await agent.close()
            pool.close()

        return EmployeeFinderOutcome(
            employee_ids=submission.employee_ids,
            match_reasons=dict(submission.match_reasons),
            explanation=submission.explanation,
            submitted=submission.submitted,
        )
