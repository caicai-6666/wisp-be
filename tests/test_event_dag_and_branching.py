"""T-027 显式因果 DAG（第 9 表 wisp_event_edges）7 大端到端场景回归（隔离 MySQL + RelayMinerService + AgentRuntime + Temporal 回放）。"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from agent_core import ToolRegistry
from agent_core.core.json_codec import ModelActionRejected
from agent_core.core.tool.hooks import ToolHookContext
from agent_core.core.workspace import WorkspacePayload
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from app.agent.relay_miner.activities import RelayMinerActivities
from app.agent.relay_miner.contracts import (
    MineNextNewEventInput,
    RelayMinerRunOptions,
    RelayMiningWorkflowInput,
    SweepOrExtendEventInput,
    VerifyStagingEventOutput,
    WORKFLOW_NAME,
)
from app.agent.relay_miner.runtime import RelayMinerService, TracerIncompleteError
from app.agent.relay_miner.tool import TraceDecision, build_relay_tracer_tools
from app.agent.relay_miner.workflow import RelayMiningWorkflow
from app.agent.wisp import WispAgentManager
from app.config import PROJECT_ROOT, Settings, load_settings
from app.config.app import AppSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.model import (
    EventEdgeInput,
    EventItemInput,
    new_uuid_v4,
    to_mysql_utc_naive,
)
from app.repository import (
    ArtifactRepository,
    EmployeeRepository,
    EventRepository,
    GuidanceNoteRepository,
    RelayRepository,
    WorkNoteRepository,
)
from app.service import (
    ArtifactService,
    EventService,
    GuidanceNoteService,
    RelayService,
    WorkNoteService,
)
from app.service.errors import InvalidInputError
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)


def _tool_names_in(tools: list[dict[str, Any]] | None) -> set[str]:
    return {t["function"]["name"] for t in (tools or [])}


def _last_user_text(messages: list[dict[str, Any]]) -> str:
    for msg in reversed(messages):
        if msg.get("role") == "user":
            return str(msg.get("content") or "")
    return ""


def _tool_call_count(messages: list[dict[str, Any]], name: str) -> int:
    cnt = 0
    for msg in messages:
        if msg.get("role") == "assistant":
            for tc in msg.get("tool_calls") or []:
                if tc.get("function", {}).get("name") == name:
                    cnt += 1
    return cnt


def _last_tool_text(messages: list[dict[str, Any]]) -> str:
    for msg in reversed(messages):
        if msg.get("role") == "tool":
            return str(msg.get("content") or "")
    return ""


async def _seed_employees(db: MySQLResource, emp_ids: tuple[str, ...] = ("A", "B", "C", "D", "E", "F")) -> None:
    repo = EmployeeRepository(db)
    for eid in emp_ids:
        await repo.create(
            employee_id=eid,
            display_name=f"员工{eid}",
            auth_subject=f"sub-dag-{eid}",
            wisp_tree_id=f"tree-dag-{eid}",
            department=f"部门{eid}",
            title="成员",
        )


async def _insert_relay(
    db: MySQLResource,
    *,
    from_emp: str,
    to_emp: str,
    summary: str,
    created_at: datetime,
    intent: str = "ask",
    correlation_id: str | None = None,
    parent_relay_id: str | None = None,
    hop_count: int = 0,
    no_reply_needed: bool = False,
    status: str = "waiting_reply",
) -> str:
    rid = new_uuid_v4()
    corr = correlation_id or new_uuid_v4()
    ts = to_mysql_utc_naive(created_at)
    async with db.transaction() as cur:
        await cur.execute(
            "INSERT INTO wisp_relays ("
            "relay_id, correlation_id, parent_relay_id, from_employee_id, to_employee_id, "
            "intent, hop_count, no_reply_needed, status, summary, expected_items_json, "
            "reply_summary, cited_note_ids_json, owner_notified_at, voice_reminded_at, "
            "version, created_at, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, NULL, NULL, 1, %s, %s)",
            (
                rid,
                corr,
                parent_relay_id,
                from_emp,
                to_emp,
                intent,
                hop_count,
                1 if no_reply_needed else 0,
                status,
                summary,
                "[]",
                "[]",
                ts,
                ts,
            ),
        )
    return rid


async def _insert_note(
    db: MySQLResource,
    *,
    employee_id: str,
    content: str,
    created_at: datetime,
    withdrawn_at: datetime | None = None,
    data_dir: Path | None = None,
) -> str:
    nid = new_uuid_v4()
    ts = to_mysql_utc_naive(created_at)
    w_ts = to_mysql_utc_naive(withdrawn_at) if withdrawn_at is not None else None
    rel_path = f"dag/{nid[:8]}.md"
    raw_bytes = content.encode("utf-8")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    size_bytes = len(raw_bytes)
    line_count = 0 if size_bytes == 0 else content.count("\n") + 1
    first_line = content.splitlines()[0].strip() if content.splitlines() else ""
    title = first_line[:200]
    description = first_line[:500]
    if data_dir is not None and withdrawn_at is None:
        target = data_dir / "work_notes" / employee_id / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw_bytes)
    async with db.transaction() as cur:
        await cur.execute(
            "INSERT INTO wisp_work_notes ("
            "note_id, employee_id, source_task_id, source_message_id, idempotency_key, "
            "category, relative_path, title, description, sha256, size_bytes, line_count, "
            "tags_json, visibility, supersedes_note_id, withdrawn_at, "
            "version, created_at, updated_at"
            ") VALUES (%s, %s, NULL, NULL, %s, 'fact', %s, %s, %s, %s, %s, %s, '[]', 'private', NULL, %s, 1, %s, %s)",
            (nid, employee_id, f"idem-{nid}", rel_path, title, description, digest, size_bytes, line_count, w_ts, ts, ts),
        )
    return nid


async def _sql_edges(db: MySQLResource, event_id: str) -> list[tuple[str, str, str, str, str | None, str]]:
    async with db.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT parent_relay_id, child_relay_id, edge_type, link_basis, evidence_note_id, reason "
                "FROM wisp_event_edges WHERE event_id = %s "
                "ORDER BY parent_relay_id ASC, child_relay_id ASC",
                (event_id,),
            )
            return list(await cur.fetchall())


async def _sql_item_depths(db: MySQLResource, event_id: str) -> dict[str, int]:
    async with db.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT relay_id, hop_order FROM wisp_event_items WHERE event_id = %s",
                (event_id,),
            )
            return {str(r[0]): int(r[1]) for r in await cur.fetchall()}


def _build_stack(db: MySQLResource, tmp_path: Path, provider: FakeChatProvider) -> dict[str, Any]:
    base = load_settings()
    settings = Settings(
        app=AppSettings(data_dir=tmp_path / "data", auth_secret_key="dag-test-secret-key-32-chars-min"),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=5, guidance_max_active=5),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )
    emp_repo = EmployeeRepository(db)
    art_repo = ArtifactRepository(db)
    note_repo = WorkNoteRepository(db)
    relay_repo = RelayRepository(db, max_hops=5)
    guide_repo = GuidanceNoteRepository(db, max_active=5)
    event_repo = EventRepository(db)
    work_note_svc = WorkNoteService(note_repo, data_dir=settings.app.data_dir)
    art_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=art_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    event_svc = EventService(event_repo, artifact_service=art_svc, work_note_service=work_note_svc)
    manager = WispAgentManager(
        settings=settings,
        mysql=db,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=art_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=provider,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    manager.start()
    miner = RelayMinerService(
        wisp_manager=manager,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=art_svc,
        guidance_service=guide_svc,
        event_service=event_svc,
        heartbeat_interval_seconds=0.05,
    )
    return {
        "manager": manager,
        "miner": miner,
        "emp_repo": emp_repo,
        "relay_repo": relay_repo,
        "note_repo": note_repo,
        "note_svc": work_note_svc,
        "event_repo": event_repo,
        "event_svc": event_svc,
        "art_svc": art_svc,
        "guide_svc": guide_svc,
    }


@pytest.mark.asyncio
async def test_scenario1_trailing_multi_branch_and_cross_round_attachment(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 1：尾部多分叉 + 跨轮分支骨架注入 + 精准贴点（绝不交叉错贴）。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 1, 9, 0, 0, tzinfo=timezone.utc)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="总需求发起", created_at=t0)
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="硬件评估分支", created_at=t0 + timedelta(minutes=10))
    r_bd = await _insert_relay(isolated_mysql, from_emp="B", to_emp="D", summary="法务合规分支", created_at=t0 + timedelta(minutes=12))
    r_ce = await _insert_relay(isolated_mysql, from_emp="C", to_emp="E", summary="硬件采购询价", created_at=t0 + timedelta(minutes=50))
    r_df = await _insert_relay(isolated_mysql, from_emp="D", to_emp="F", summary="法务条款复核", created_at=t0 + timedelta(minutes=55))

    captured_prompts: list[str] = []
    round_state = {"round": 1}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_closure_verdict" in names:
            if _tool_call_count(messages, "consult_employee_avatar") == 0:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "A", "question": "办结了吗？"})
            if _tool_call_count(messages, "submit_closure_verdict") == 0:
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "still_open", "root_confirmed": False, "leaf_all_clear": False, "reason": "仍有硬件与法务子线"},
                )
            return make_finish_completion("done")
        if "read_owner_work_notes" in names and "consult_employee_avatar" not in names:
            return make_finish_completion("两条分支还在等下游确认。")
        if "submit_trace_result" in names:
            user_text = _last_user_text(messages)
            captured_prompts.append(user_text)
            if round_state["round"] == 1:
                if _tool_call_count(messages, "inspect_employee_window") == 0:
                    return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
                if _tool_call_count(messages, "submit_trace_result") == 0:
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_ab, r_bc, r_bd],
                            "title": "跨部门立项并行评估",
                            "summary": "A 发起后分叉硬件与法务两支。",
                            "edge_attachments": [
                                {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "branch", "reason": "分叉硬件线"},
                                {"child_relay_id": r_bd, "parent_relay_ids": [r_ab], "edge_type": "branch", "reason": "分叉法务线"},
                            ],
                        },
                    )
                return make_finish_completion("done")
            # Round 2: extend 阶段应收到含 [活跃分支末端] 的骨架，分别把 r_ce 贴到 r_bc、r_df 贴到 r_bd
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "C", "limit": 20})
            if _tool_call_count(messages, "inspect_employee_window") == 1:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "D", "limit": 20})
            if _tool_call_count(messages, "submit_trace_result") == 0:
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_ce, r_df],
                        "edge_attachments": [
                            {"child_relay_id": r_ce, "parent_relay_ids": [r_bc], "edge_type": "continue", "reason": "硬件线推进"},
                            {"child_relay_id": r_df, "parent_relay_ids": [r_bd], "edge_type": "continue", "reason": "法务线推进"},
                        ],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(40)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        r1_cutoff = t0 + timedelta(minutes=30)
        res1 = await stack["miner"].run_local(
            run_id="dag-s1-r1",
            options=RelayMinerRunOptions(cutoff_at_iso=r1_cutoff.isoformat(), stage2_enabled=False, closure_check_cooldown_hours=0),
        )
        assert len(res1.created_event_ids) == 1
        eid = res1.created_event_ids[0]
        assert await _sql_item_depths(isolated_mysql, eid) == {r_ab: 0, r_bc: 1, r_bd: 1}

        round_state["round"] = 2
        r2_cutoff = t0 + timedelta(hours=2)
        await stack["miner"].run_local(
            run_id="dag-s1-r2",
            options=RelayMinerRunOptions(cutoff_at_iso=r2_cutoff.isoformat(), stage2_enabled=False, closure_check_cooldown_hours=0),
        )

        # 验证 Round 2 extend 提示词确实注入了分支骨架与 [活跃分支末端]
        extend_prompt = captured_prompts[-1]
        assert "当前事件分支骨架" in extend_prompt
        assert "[活跃分支末端]" in extend_prompt
        assert r_bc in extend_prompt and r_bd in extend_prompt

        # SQL 直查边表与真实拓扑深度
        edges = await _sql_edges(isolated_mysql, eid)
        edge_pairs = {(p, c, et) for p, c, et, _lb, _nid, _r in edges}
        assert edge_pairs == {
            (r_ab, r_bc, "branch"),
            (r_ab, r_bd, "branch"),
            (r_bc, r_ce, "continue"),
            (r_bd, r_df, "continue"),
        }
        depths = await _sql_item_depths(isolated_mysql, eid)
        assert depths == {r_ab: 0, r_bc: 1, r_bd: 1, r_ce: 2, r_df: 2}
        topo = await stack["event_svc"].get_event_topology(eid)
        assert set(topo.open_tip_relay_ids) == {r_ce, r_df}
        assert set(topo.leaf_employee_ids) == {"E", "F"}
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_scenario2_same_person_dual_branches_preserve_open_tip(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 2：同人 C 承担两条并行子线，仅推进子线 1 时子线 2 仍保留活跃分支末端。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 2, 9, 0, 0, tzinfo=timezone.utc)
    r_b1 = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="子线1：报价确认", created_at=t0)
    r_b2 = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="子线2：交付 SLA", created_at=t0 + timedelta(minutes=5))
    r_ce = await _insert_relay(isolated_mysql, from_emp="C", to_emp="E", summary="子线1转 E 审批", created_at=t0 + timedelta(minutes=20))

    provider = FakeChatProvider([])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        c = await stack["event_svc"].create_event(
            title="同人双分支事件",
            summary="B 同时派 C 处理两项独立子线",
            items=[
                EventItemInput(relay_id=r_b1, role_in_event="root_seed"),
                EventItemInput(relay_id=r_b2, role_in_event="branch"),
            ],
            edges=[
                EventEdgeInput(parent_relay_id=r_b1, child_relay_id=r_b2, edge_type="branch", reason="同人并行子线"),
            ],
        )
        appended = await stack["event_svc"].append_event(
            c.event.event_id,
            expected_version=c.event.version,
            items=[EventItemInput(relay_id=r_ce, role_in_event="followup")],
            edges=[EventEdgeInput(parent_relay_id=r_b1, child_relay_id=r_ce, edge_type="continue", reason="仅推进子线1")],
        )
        topo = await stack["event_svc"].get_event_topology(appended.event.event_id)
        assert set(topo.open_tip_relay_ids) == {r_b2, r_ce}
        assert set(topo.leaf_employee_ids) == {"C", "E"}
        depths = await _sql_item_depths(isolated_mysql, appended.event.event_id)
        assert depths == {r_b1: 0, r_b2: 1, r_ce: 1}
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_scenario3_reply_back_diamond_merge_join_and_closure(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 3：A→B 分叉 B→C/B→D、分别 reply_back 回 B、merge_join 双父汇合 B→A 并闭环归档 done。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 3, 9, 0, 0, tzinfo=timezone.utc)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="立项问询", created_at=t0)
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="查预算", created_at=t0 + timedelta(minutes=5))
    r_bd = await _insert_relay(isolated_mysql, from_emp="B", to_emp="D", summary="查合规", created_at=t0 + timedelta(minutes=6))
    r_cb = await _insert_relay(isolated_mysql, from_emp="C", to_emp="B", summary="预算通过", created_at=t0 + timedelta(minutes=15), intent="reply")
    r_db = await _insert_relay(isolated_mysql, from_emp="D", to_emp="B", summary="合规通过", created_at=t0 + timedelta(minutes=18), intent="reply")
    r_ba = await _insert_relay(isolated_mysql, from_emp="B", to_emp="A", summary="汇总答复立项通过", created_at=t0 + timedelta(minutes=25), intent="reply")

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "read_owner_work_notes" in names and "consult_employee_avatar" not in names:
            return make_finish_completion("已全部办结，无未完阻塞。")
        if "submit_closure_verdict" in names:
            if _tool_call_count(messages, "consult_employee_avatar") == 0:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "A", "question": "确认办结？"})
            if _tool_call_count(messages, "submit_closure_verdict") == 0:
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "confirmed_done", "root_confirmed": True, "leaf_all_clear": True, "reason": "汇合答复已闭环"},
                )
            return make_finish_completion("done")
        if "submit_trace_result" in names:
            if _tool_call_count(messages, "submit_trace_result") == 0:
                return make_tool_call_completion("submit_trace_result", {"matched_relay_ids": []})
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(20)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        ev = await stack["event_svc"].create_event(
            title="菱形合流闭环事件",
            summary="分叉核对后双向回传并合流答复发起人",
            items=[
                EventItemInput(relay_id=r_ab, role_in_event="root_seed"),
                EventItemInput(relay_id=r_bc, role_in_event="branch"),
                EventItemInput(relay_id=r_bd, role_in_event="branch"),
                EventItemInput(relay_id=r_cb, role_in_event="intermediate"),
                EventItemInput(relay_id=r_db, role_in_event="intermediate"),
                EventItemInput(relay_id=r_ba, role_in_event="merge_join"),
            ],
            edges=[
                EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="branch"),
                EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bd, edge_type="branch"),
                EventEdgeInput(parent_relay_id=r_bc, child_relay_id=r_cb, edge_type="reply_back"),
                EventEdgeInput(parent_relay_id=r_bd, child_relay_id=r_db, edge_type="reply_back"),
                EventEdgeInput(parent_relay_id=r_cb, child_relay_id=r_ba, edge_type="merge_join"),
                EventEdgeInput(parent_relay_id=r_db, child_relay_id=r_ba, edge_type="merge_join"),
            ],
        )
        eid = ev.event.event_id
        depths = await _sql_item_depths(isolated_mysql, eid)
        assert depths == {r_ab: 0, r_bc: 1, r_bd: 1, r_cb: 2, r_db: 2, r_ba: 3}
        edges = await _sql_edges(isolated_mysql, eid)
        merge_parents = {p for p, c, et, _lb, _nid, _r in edges if c == r_ba and et == "merge_join"}
        assert merge_parents == {r_cb, r_db}
        topo = await stack["event_svc"].get_event_topology(eid)
        assert topo.open_tip_relay_ids == (r_ba,)
        assert topo.root_employee_ids == ("A",)
        assert topo.leaf_employee_ids == ("A",)

        # Step 1a 核实归档为 done
        res = await stack["miner"].run_local(
            run_id="dag-s3-close",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(t0 + timedelta(hours=1)).isoformat(),
                stage2_enabled=False,
                closure_check_cooldown_hours=0,
            ),
        )
        assert res.archived_done_event_ids == [eid]
        archived = await stack["event_svc"].get_event(eid)
        assert archived is not None and archived.status == "done" and archived.closed_at is not None
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_scenario4_hard_chain_deterministic_auto_edges(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 4：硬链自动贴点（EventService + 真实 AgentRuntime 骨架/无手填边 + 反向硬链与非法方向拦截）。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 4, 9, 0, 0, tzinfo=timezone.utc)
    corr = new_uuid_v4()
    r1 = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="首跳", created_at=t0, correlation_id=corr)
    r2 = await _insert_relay(
        isolated_mysql,
        from_emp="B",
        to_emp="C",
        summary="带显式父指针续接",
        created_at=t0 + timedelta(minutes=5),
        correlation_id=corr,
        parent_relay_id=r1,
        hop_count=1,
    )
    r3 = await _insert_relay(
        isolated_mysql,
        from_emp="C",
        to_emp="B",
        summary="同链无父指针反向回复",
        created_at=t0 + timedelta(minutes=10),
        correlation_id=corr,
        parent_relay_id=None,
        hop_count=2,
        intent="reply",
    )
    r_ba_hard = await _insert_relay(
        isolated_mysql,
        from_emp="B",
        to_emp="A",
        summary="显式父指针精确反向回复",
        created_at=t0 + timedelta(minutes=12),
        correlation_id=corr,
        parent_relay_id=r1,
        hop_count=1,
        intent="reply",
    )

    # 真实 AgentRuntime + FakeChatProvider 路径的另一组多跳硬链
    corr_e2e = new_uuid_v4()
    h1 = await _insert_relay(isolated_mysql, from_emp="D", to_emp="E", summary="硬链骨架首跳", created_at=t0 + timedelta(minutes=20), correlation_id=corr_e2e)
    h2 = await _insert_relay(
        isolated_mysql,
        from_emp="E",
        to_emp="F",
        summary="硬链骨架显式续接",
        created_at=t0 + timedelta(minutes=25),
        correlation_id=corr_e2e,
        parent_relay_id=h1,
        hop_count=1,
    )
    h3 = await _insert_relay(
        isolated_mysql,
        from_emp="F",
        to_emp="E",
        summary="硬链骨架反向回传",
        created_at=t0 + timedelta(minutes=30),
        correlation_id=corr_e2e,
        parent_relay_id=None,
        hop_count=2,
        intent="reply",
    )

    captured_prompts: list[str] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            captured_prompts.append(_last_user_text(messages))
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "E", "limit": 20})
            if _tool_call_count(messages, "submit_trace_result") == 0:
                return make_tool_call_completion(
                    "submit_trace_result",
                    {"matched_relay_ids": [h1, h2, h3], "title": "硬链自动贴点 E2E"},
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(10)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        # 1. EventService 直接传 edges=[] 禁用 legacy_backfill（置 done 避免干扰后续 Step 2 run_local）
        ev = await stack["event_svc"].create_event(
            title="硬链自动贴点",
            summary="无手填 edges",
            items=[EventItemInput(relay_id=r1), EventItemInput(relay_id=r2), EventItemInput(relay_id=r3)],
            edges=[],
            status="done",
        )
        edges = await _sql_edges(isolated_mysql, ev.event.event_id)
        by_pair = {(p, c): (et, lb) for p, c, et, lb, _nid, _r in edges}
        assert by_pair == {
            (r1, r2): ("continue", "explicit_parent_id"),
            (r2, r3): ("reply_back", "same_correlation"),
        }
        assert await _sql_item_depths(isolated_mysql, ev.event.event_id) == {r1: 0, r2: 1, r3: 2}

        # 2. 显式父指针精确反向手填 continue -> 仍落 reply_back/explicit_parent_id；非法手填 direction 不被自动修正绕过
        ev_rev = await stack["event_svc"].create_event(
            title="反向硬链强制 reply_back",
            summary="手填 continue 不得掩盖反向回复",
            items=[EventItemInput(relay_id=r1), EventItemInput(relay_id=r_ba_hard)],
            edges=[EventEdgeInput(parent_relay_id=r1, child_relay_id=r_ba_hard, edge_type="continue")],
            status="done",
        )
        rev_edges = await _sql_edges(isolated_mysql, ev_rev.event.event_id)
        assert [(p, c, et, lb) for p, c, et, lb, _n, _r in rev_edges] == [
            (r1, r_ba_hard, "reply_back", "explicit_parent_id")
        ]
        # 精确反向手填 branch -> 拒绝
        with pytest.raises(InvalidInputError):
            await stack["event_svc"].create_event(
                title="反向误标 branch",
                summary="应拒绝",
                items=[EventItemInput(relay_id=r1), EventItemInput(relay_id=r_ba_hard)],
                edges=[EventEdgeInput(parent_relay_id=r1, child_relay_id=r_ba_hard, edge_type="branch")],
            )
        # 非反向硬链手填 reply_back -> 绝不自动修正为 continue，必须拒绝
        with pytest.raises(InvalidInputError):
            await stack["event_svc"].create_event(
                title="非反向误标 reply_back",
                summary="应拒绝",
                items=[EventItemInput(relay_id=r1), EventItemInput(relay_id=r2)],
                edges=[EventEdgeInput(parent_relay_id=r1, child_relay_id=r2, edge_type="reply_back")],
            )
        # 单父硬链手填 merge_join -> 绝不自动修正为 continue，必须拒绝
        with pytest.raises(InvalidInputError):
            await stack["event_svc"].create_event(
                title="单父硬链误标 merge_join",
                summary="应拒绝",
                items=[EventItemInput(relay_id=r1), EventItemInput(relay_id=r2)],
                edges=[EventEdgeInput(parent_relay_id=r1, child_relay_id=r2, edge_type="merge_join")],
            )

        # 3. 真实 AgentRuntime + FakeChatProvider 路径（无手填 edge_attachments）
        res = await stack["miner"].run_local(
            run_id="dag-s4-e2e",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(t0 + timedelta(hours=1)).isoformat(),
                stage2_enabled=False,
                max_events_per_run=1,
            ),
        )
        assert len(res.created_event_ids) == 1
        assert captured_prompts
        assert "当前事件分支骨架" in captured_prompts[0]
        assert "[活跃分支末端]" in captured_prompts[0]
        e2e_eid = res.created_event_ids[0]
        e2e_edges = await _sql_edges(isolated_mysql, e2e_eid)
        assert {(p, c): (et, lb) for p, c, et, lb, _n, _r in e2e_edges} == {
            (h1, h2): ("continue", "explicit_parent_id"),
            (h2, h3): ("reply_back", "same_correlation"),
        }
        assert await _sql_item_depths(isolated_mysql, e2e_eid) == {h1: 0, h2: 1, h3: 2}
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_scenario5_indirect_handoff_evidence_note_gate(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 5：indirect_handoff 凭据门禁 + SealedTextGuard 全形态（5字/1字/长/peeked/敏感原件）+ 真实 AgentRuntime 重贴。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 5, 9, 0, 0, tzinfo=timezone.utc)
    cutoff = t0 + timedelta(hours=1)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="线上问询", created_at=t0)
    r_cd = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="线下口头转交后发起", created_at=t0 + timedelta(minutes=20))

    raw_note_content = "乙线下口头把该需求转交丙继续跟进报价细节。"
    short_5_note = "暗语甲乙丙"
    single_1_note = "秘"
    peek_5_note = "口诀丙丁戊"
    secret_artifact_text = "绝密标书五字"

    data_dir = tmp_path / "data"
    n_valid = await _insert_note(isolated_mysql, employee_id="B", content=raw_note_content, created_at=t0 + timedelta(minutes=10), data_dir=data_dir)
    n_short5 = await _insert_note(isolated_mysql, employee_id="B", content=short_5_note, created_at=t0 + timedelta(minutes=11), data_dir=data_dir)
    n_single1 = await _insert_note(isolated_mysql, employee_id="B", content=single_1_note, created_at=t0 + timedelta(minutes=12), data_dir=data_dir)
    n_peek5 = await _insert_note(isolated_mysql, employee_id="B", content=peek_5_note, created_at=t0 + timedelta(minutes=13), data_dir=data_dir)
    n_withdrawn = await _insert_note(
        isolated_mysql,
        employee_id="B",
        content="已撤回的转交记录笔记内容",
        created_at=t0 + timedelta(minutes=10),
        withdrawn_at=t0 + timedelta(minutes=15),
        data_dir=data_dir,
    )
    n_unrelated = await _insert_note(isolated_mysql, employee_id="F", content="无关员工的笔记内容", created_at=t0 + timedelta(minutes=10), data_dir=data_dir)
    n_future = await _insert_note(isolated_mysql, employee_id="B", content="冻结边界之后补写的笔记", created_at=cutoff + timedelta(minutes=30), data_dir=data_dir)

    # 为真实 AgentRuntime E2E 路径准备一条已归属 B->C 桥接记录以展开 BFS 邻接（与待挖掘新链独立）
    r_bc_claimed = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="历史协作（已归档上下文）", created_at=t0 + timedelta(minutes=5))
    r_ab2 = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="E2E 线上起点", created_at=t0 + timedelta(minutes=25))
    r_cd2 = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="E2E 线下转交后新链", created_at=t0 + timedelta(minutes=35))

    tracer_tool_names_seen: list[set[str]] = []
    tracer_messages_seen: list[str] = []
    tool_feedbacks: list[str] = []
    phase_box = {"phase": 1, "attempt": 0}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            tracer_tool_names_seen.append(names)
            for msg in messages:
                tracer_messages_seen.append(str(msg.get("content") or ""))
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
            if _tool_call_count(messages, "inspect_employee_window") == 1:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "C", "limit": 20})
            if _tool_call_count(messages, "peek_employee_work_notes") == 0:
                return make_tool_call_completion("peek_employee_work_notes", {"employee_id": "B", "limit": 20})
            if phase_box["phase"] == 1:
                # 轮次 1（dry_run）：连续 2 次拒绝（<= max_consecutive_errors）+ 第 3 次合规收口
                if phase_box["attempt"] == 0:
                    phase_box["attempt"] = 1
                    # Attempt 1：reason 嵌入 peeked_notes 的 5 字笔记原文 -> correctable 拒绝
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_ab2, r_cd2],
                            "title": "口头转交 E2E 预演",
                            "edge_attachments": [
                                {
                                    "child_relay_id": r_cd2,
                                    "parent_relay_ids": [r_ab2],
                                    "edge_type": "indirect_handoff",
                                    "evidence_note_id": n_valid,
                                    "reason": f"参考{peek_5_note}转交",
                                }
                            ],
                        },
                    )
                tool_feedbacks.append(_last_tool_text(messages))
                if phase_box["attempt"] == 1:
                    phase_box["attempt"] = 2
                    # Attempt 2：reason 泄露参与员工 B 的敏感/待审原件 -> correctable 拒绝
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_ab2, r_cd2],
                            "title": "口头转交 E2E 预演",
                            "edge_attachments": [
                                {
                                    "child_relay_id": r_cd2,
                                    "parent_relay_ids": [r_ab2],
                                    "edge_type": "indirect_handoff",
                                    "evidence_note_id": n_valid,
                                    "reason": f"依据{secret_artifact_text}转交",
                                }
                            ],
                        },
                    )
                if phase_box["attempt"] == 2:
                    phase_box["attempt"] = 3
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_ab2, r_cd2],
                            "title": "口头转交 E2E 预演",
                            "edge_attachments": [
                                {
                                    "child_relay_id": r_cd2,
                                    "parent_relay_ids": [r_ab2],
                                    "edge_type": "indirect_handoff",
                                    "evidence_note_id": n_valid,
                                    "reason": "预演脱敏转交",
                                }
                            ],
                        },
                    )
                return make_finish_completion("done")
            # 轮次 2（真实落库）：连续 2 次拒绝 + 第 3 次合规落库
            if phase_box["attempt"] == 0:
                phase_box["attempt"] = 1
                # Attempt 1：无凭据 indirect_handoff -> correctable 拒绝
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_ab2, r_cd2],
                        "title": "口头转交 E2E",
                        "edge_attachments": [
                            {"child_relay_id": r_cd2, "parent_relay_ids": [r_ab2], "edge_type": "indirect_handoff", "reason": "线下转交"}
                        ],
                    },
                )
            tool_feedbacks.append(_last_tool_text(messages))
            if phase_box["attempt"] == 1:
                phase_box["attempt"] = 2
                # Attempt 2：reason 嵌入 5 字合成笔记原文 -> correctable 拒绝
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_ab2, r_cd2],
                        "title": "口头转交 E2E",
                        "edge_attachments": [
                            {
                                "child_relay_id": r_cd2,
                                "parent_relay_ids": [r_ab2],
                                "edge_type": "indirect_handoff",
                                "evidence_note_id": n_valid,
                                "reason": f"依据{short_5_note}记录",
                            }
                        ],
                    },
                )
            if phase_box["attempt"] == 2:
                phase_box["attempt"] = 3
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_ab2, r_cd2],
                        "title": "口头转交 E2E",
                        "edge_attachments": [
                            {
                                "child_relay_id": r_cd2,
                                "parent_relay_ids": [r_ab2],
                                "edge_type": "indirect_handoff",
                                "evidence_note_id": n_valid,
                                "reason": "线下口头转交跟进",
                            }
                        ],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        # 上传员工 B 的敏感待审文本原件（仅用于防泄守卫，绝不暴露给 tracer）
        await stack["art_svc"].upload_artifact(
            "B",
            filename="secret-bid.txt",
            content_bytes=secret_artifact_text.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )

        items = [EventItemInput(relay_id=r_ab), EventItemInput(relay_id=r_cd)]
        bad_note_ids: list[str | None] = [None, new_uuid_v4(), n_withdrawn, n_unrelated, n_future]
        for bad_nid in bad_note_ids:
            with pytest.raises(InvalidInputError):
                await stack["event_svc"].create_event(
                    title="口头转交非法测试",
                    summary="应被拒绝",
                    items=items,
                    edges=[
                        EventEdgeInput(
                            parent_relay_id=r_ab,
                            child_relay_id=r_cd,
                            edge_type="indirect_handoff",
                            evidence_note_id=bad_nid,
                            reason="线下转交",
                        )
                    ],
                    cutoff_at=cutoff,
                )

        # 门禁 6：长笔记原文、5 字短笔记嵌入、1 字单字精确、敏感原件片段均必须拦截
        for leaked_note_id, bad_reason in [
            (n_valid, raw_note_content),
            (n_short5, f"依据{short_5_note}记录"),
            (n_single1, single_1_note),
            (n_single1, f" {single_1_note} "),
            (n_valid, f"依据{secret_artifact_text}转交"),
        ]:
            with pytest.raises(InvalidInputError):
                await stack["event_svc"].create_event(
                    title="理由泄密测试",
                    summary="应被拒绝",
                    items=items,
                    edges=[
                        EventEdgeInput(
                            parent_relay_id=r_ab,
                            child_relay_id=r_cd,
                            edge_type="indirect_handoff",
                            evidence_note_id=leaked_note_id,
                            reason=bad_reason,
                        )
                    ],
                    cutoff_at=cutoff,
                )

        # 合法真实未撤回同期相关人笔记 + 脱敏短理由 -> 成功且强制 work_note_backed（置 done 避免干扰后续 Step 2 run_local）
        ok = await stack["event_svc"].create_event(
            title="口头转交成功链",
            summary="B 口头转交 C 继续处理",
            items=items,
            edges=[
                EventEdgeInput(
                    parent_relay_id=r_ab,
                    child_relay_id=r_cd,
                    edge_type="indirect_handoff",
                    link_basis="llm_inferred",  # 应被强制改写为 work_note_backed
                    evidence_note_id=n_valid,
                    reason="依据工作记录线下转交",
                )
            ],
            cutoff_at=cutoff,
            status="done",
        )
        edges = await _sql_edges(isolated_mysql, ok.event.event_id)
        assert edges == [(r_ab, r_cd, "indirect_handoff", "work_note_backed", n_valid, "依据工作记录线下转交")]

        # 为 AgentRuntime 路径认领历史桥接记录（r_ab2, r_cd2 保持未认领待挖掘）
        await stack["event_svc"].create_event(
            title="历史桥接",
            summary="仅提供 BFS 邻接",
            items=[EventItemInput(relay_id=r_bc_claimed, role_in_event="root_seed")],
            status="done",
        )

        # 轮次 1（dry_run）：验证 peeked_notes 5 字嵌入 + 敏感原件拦截 + 当轮纠偏
        dry_res = await stack["miner"].run_local(
            run_id="dag-s5-e2e-dry",
            options=RelayMinerRunOptions(
                cutoff_at_iso=cutoff.isoformat(),
                stage2_enabled=False,
                max_events_per_run=1,
                dry_run=True,
            ),
        )
        assert dry_res.created_event_ids == []
        assert phase_box["attempt"] == 3

        # 轮次 2（真实落库）：验证无凭据 + 5 字笔记嵌入 + 当轮重贴落库
        phase_box["phase"] = 2
        phase_box["attempt"] = 0
        res = await stack["miner"].run_local(
            run_id="dag-s5-e2e",
            options=RelayMinerRunOptions(
                cutoff_at_iso=cutoff.isoformat(),
                stage2_enabled=False,
                max_events_per_run=1,
            ),
        )
        assert len(res.created_event_ids) == 1
        assert phase_box["attempt"] == 3
        assert len(tool_feedbacks) >= 4
        for tset in tracer_tool_names_seen:
            assert "inspect_artifact" not in tset
            assert "read_employee_artifact_chunk" not in tset
            assert "list_employee_artifacts" not in tset
        # 校验服务端注入的上下文中从未出现敏感原件全文（仅 model 自己发出的第 2 次 tool_call 参数不含在 content）
        assert all(secret_artifact_text not in txt for txt in tracer_messages_seen)

        e2e_edges = await _sql_edges(isolated_mysql, res.created_event_ids[0])
        assert e2e_edges == [(r_ab2, r_cd2, "indirect_handoff", "work_note_backed", n_valid, "线下口头转交跟进")]
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_scenario6_adversarial_gates_zero_dirty_data_and_same_turn_recovery(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 6：全部对抗性拦截（多根/孤岛/倾倒/冲突重申/伪凭据/合并断链/倒挂/环/R1）零脏数据 + 真实 AgentRuntime 同轮纠偏。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 6, 9, 0, 0, tzinfo=timezone.utc)
    cutoff = t0 + timedelta(hours=2)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="起点", created_at=t0)
    r_db = await _insert_relay(isolated_mysql, from_emp="D", to_emp="B", summary="第二无父根", created_at=t0 + timedelta(minutes=2))
    r_ba = await _insert_relay(isolated_mysql, from_emp="B", to_emp="A", summary="双根汇合目标", created_at=t0 + timedelta(minutes=5))
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="续接", created_at=t0 + timedelta(minutes=10))
    r_cd = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="下游", created_at=t0 + timedelta(minutes=20))
    r_ef = await _insert_relay(isolated_mysql, from_emp="E", to_emp="F", summary="孤立子链", created_at=t0 + timedelta(minutes=30))
    r_same_ts_1 = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="同秒环1", created_at=t0 + timedelta(minutes=40))
    r_same_ts_2 = await _insert_relay(isolated_mysql, from_emp="C", to_emp="B", summary="同秒环2", created_at=t0 + timedelta(minutes=40))

    other_ev_holder: dict[str, str] = {}
    extend_step = {"phase": 1, "n": 0}
    extend_feedbacks: list[str] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
            if extend_step["phase"] == 1:
                # 轮次 1（dry_run）：连续 2 次无桥合并拒绝（<= max_consecutive_errors）+ 第 3 次合规收口
                if extend_step["n"] == 0:
                    extend_step["n"] = 1
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {"matched_relay_ids": [], "merge_target_event_id": other_ev_holder["id"]},
                    )
                extend_feedbacks.append(_last_tool_text(messages))
                if extend_step["n"] == 1:
                    extend_step["n"] = 2
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_bc],
                            "merge_target_event_id": other_ev_holder["id"],
                            "edge_attachments": [{"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"}],
                        },
                    )
                if extend_step["n"] == 2:
                    extend_step["n"] = 3
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_bc],
                            "edge_attachments": [{"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"}],
                        },
                    )
                return make_finish_completion("done")
            # 轮次 2（真实落库）：连续 2 次方向/冲突拒绝 + 第 3 次合规落库
            if extend_step["n"] == 0:
                extend_step["n"] = 1
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "edge_attachments": [{"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "reply_back"}],
                    },
                )
            extend_feedbacks.append(_last_tool_text(messages))
            if extend_step["n"] == 1:
                extend_step["n"] = 2
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "edge_attachments": [
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"},
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "merge_join"},
                        ],
                    },
                )
            if extend_step["n"] == 2:
                extend_step["n"] = 3
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "edge_attachments": [{"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"}],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        ev_svc: EventService = stack["event_svc"]
        # 1. 孤岛节点（edges=[] 且无硬链）
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(title="孤岛", summary="s", items=[EventItemInput(r_ab), EventItemInput(r_ef)], edges=[])
        # 2. 双无父根 merge_join（AB + DB 同指 BA）-> 仅无向连通必须拒绝
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="双根汇合",
                summary="应拒绝",
                items=[EventItemInput(r_ab), EventItemInput(r_db), EventItemInput(r_ba)],
                edges=[
                    EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_ba, edge_type="merge_join"),
                    EventEdgeInput(parent_relay_id=r_db, child_relay_id=r_ba, edge_type="merge_join"),
                ],
            )
        # 3. 时间倒挂
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="倒挂",
                summary="s",
                items=[EventItemInput(r_ab), EventItemInput(r_bc)],
                edges=[EventEdgeInput(parent_relay_id=r_bc, child_relay_id=r_ab, edge_type="reply_back")],
            )
        # 4. 自环
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="自环",
                summary="s",
                items=[EventItemInput(r_ab)],
                edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_ab, edge_type="continue")],
            )
        # 5. 环路（同时间戳双向互指）
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="环路",
                summary="s",
                items=[EventItemInput(r_same_ts_1), EventItemInput(r_same_ts_2)],
                edges=[
                    EventEdgeInput(parent_relay_id=r_same_ts_1, child_relay_id=r_same_ts_2, edge_type="continue"),
                    EventEdgeInput(parent_relay_id=r_same_ts_2, child_relay_id=r_same_ts_1, edge_type="reply_back"),
                ],
            )
        # 6. 跨人无凭据乱贴
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="跨人",
                summary="s",
                items=[EventItemInput(r_ab), EventItemInput(r_cd)],
                edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_cd, edge_type="continue")],
            )
        # 7. reply_back 方向反错
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="反向错",
                summary="s",
                items=[EventItemInput(r_ab), EventItemInput(r_bc)],
                edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="reply_back")],
            )
        # 8. 单父边伪装 merge_join
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="伪合流",
                summary="s",
                items=[EventItemInput(r_ab), EventItemInput(r_bc)],
                edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="merge_join")],
            )
        # 9. 冲突重复声明（先 continue 再单父 merge_join）必须拒绝
        with pytest.raises(InvalidInputError):
            await ev_svc.create_event(
                title="冲突重申",
                summary="s",
                items=[EventItemInput(r_ab), EventItemInput(r_bc)],
                edges=[
                    EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="continue"),
                    EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="merge_join"),
                ],
            )
        # 10. 伪造 link_basis 凭据来源必须拒绝
        for bad_basis in ("work_note_backed", "explicit_parent_id", "same_correlation"):
            with pytest.raises(InvalidInputError):
                await ev_svc.create_event(
                    title="伪凭据",
                    summary="s",
                    items=[EventItemInput(r_ab), EventItemInput(r_bc)],
                    edges=[
                        EventEdgeInput(
                            parent_relay_id=r_ab,
                            child_relay_id=r_bc,
                            edge_type="continue",
                            link_basis=bad_basis,  # type: ignore[arg-type]
                        )
                    ],
                )

        # 确认全部拒绝后零脏事件、零脏边
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM wisp_events")
                assert (await cur.fetchone())[0] == 0
                await cur.execute("SELECT COUNT(*) FROM wisp_event_edges")
                assert (await cur.fetchone())[0] == 0

        # 11. 兼容相同重复声明幂等落库 1 条边
        idem_ev = await ev_svc.create_event(
            title="相同声明幂等",
            summary="两次相同 continue 仅落 1 条",
            items=[EventItemInput(r_ab), EventItemInput(r_bc)],
            edges=[
                EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="continue"),
                EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="continue"),
            ],
        )
        assert len(await _sql_edges(isolated_mysql, idem_ev.event.event_id)) == 1
        # 重置事件表以便后续 extend 测试干净建基准事件
        async with isolated_mysql.transaction() as cur:
            await cur.execute("DELETE FROM wisp_event_edges")
            await cur.execute("DELETE FROM wisp_event_items")
            await cur.execute("DELETE FROM wisp_events")

        # 12. 真实 AgentRuntime extend 路径（经 inspect_employee_window 合法发现，零直接改 discovered 集）
        base_ev = await ev_svc.create_event(
            title="基准事件",
            summary="A->B",
            items=[EventItemInput(relay_id=r_ab, role_in_event="root_seed")],
        )
        other_ev = await ev_svc.create_event(
            title="无关孤立事件",
            summary="E->F",
            items=[EventItemInput(relay_id=r_ef, role_in_event="root_seed")],
        )
        other_ev_holder["id"] = other_ev.event.event_id

        verdict = VerifyStagingEventOutput(
            event_id=base_ev.event.event_id,
            decision="still_open",
            root_confirmed=False,
            leaf_all_clear=False,
            reason="still_open",
            initial_status="open",
            activity_watermark_iso=cutoff.isoformat(),
            next_check_after_iso=(cutoff + timedelta(hours=24)).isoformat(),
        )
        # 轮次 1（dry_run）：验证 extend 非法无桥合并（matched=[] 与 matched=[r_bc]）在提交期即被拦截且零脏写
        out_dry = await stack["miner"].sweep_or_extend_event(
            SweepOrExtendEventInput(
                run_id="dag-s6-extend-dry",
                event_id=base_ev.event.event_id,
                cutoff_at_iso=cutoff.isoformat(),
                decision=verdict,
                remaining_frozen_ids=[r_bc],
                options=RelayMinerRunOptions(cutoff_at_iso=cutoff.isoformat(), stage2_enabled=False, dry_run=True),
            )
        )
        assert out_dry.action == "extended"
        assert extend_step["n"] == 3
        assert {it.relay_id for it in await ev_svc.list_event_items(base_ev.event.event_id)} == {r_ab}

        # 轮次 2（真实落库）：验证 reply_back 反向错 + 冲突重复声明 + 同轮纠偏落库
        extend_step["phase"] = 2
        extend_step["n"] = 0
        out = await stack["miner"].sweep_or_extend_event(
            SweepOrExtendEventInput(
                run_id="dag-s6-extend",
                event_id=base_ev.event.event_id,
                cutoff_at_iso=cutoff.isoformat(),
                decision=verdict,
                remaining_frozen_ids=[r_bc],
                options=RelayMinerRunOptions(cutoff_at_iso=cutoff.isoformat(), stage2_enabled=False),
            )
        )
        assert out.action == "extended"
        assert extend_step["n"] == 3
        assert len(extend_feedbacks) >= 4
        # SQL 核验 base_ev 正确追加 r_bc，other_ev 零污染仍为 open 且仅含 r_ef
        assert {it.relay_id for it in await ev_svc.list_event_items(base_ev.event.event_id)} == {r_ab, r_bc}
        assert [(p, c, et) for p, c, et, _lb, _n, _r in await _sql_edges(isolated_mysql, base_ev.event.event_id)] == [
            (r_ab, r_bc, "continue")
        ]
        other_after = await ev_svc.get_event(other_ev.event.event_id)
        assert other_after is not None and other_after.status == "open"
        assert {it.relay_id for it in await ev_svc.list_event_items(other_ev.event.event_id)} == {r_ef}

        # 13. R1 二次非法提交（parser 失败）立即撤销先前暂存态（真实经 inspect_employee_window 发现）
        base_relays = await stack["relay_repo"].list_by_ids_for_miner([r_ab])
        base_edges = await ev_svc.list_event_edges(base_ev.event.event_id)
        decision = TraceDecision()
        reg = ToolRegistry(
            build_relay_tracer_tools(
                mode="extend",
                cutoff_at=cutoff,
                default_since=t0 - timedelta(hours=1),
                default_lookahead_hours=24,
                allowed_frozen_relay_ids={r_cd},
                max_trace_nodes=10,
                max_trace_depth=4,
                relay_repo=stack["relay_repo"],
                work_note_service=stack["note_svc"],
                event_service=ev_svc,
                decision=decision,
                seed_relays=await stack["relay_repo"].list_by_ids_for_miner([r_ab, r_bc]),
                existing_relays=await stack["relay_repo"].list_by_ids_for_miner([r_ab, r_bc]),
                existing_edges=base_edges,
                current_event_id=base_ev.event.event_id,
                artifact_service=stack["art_svc"],
            )
        )
        await reg.execute(
            "inspect_employee_window",
            reg.entries["inspect_employee_window"].arguments_model(employee_id="C"),
            hook_context=ToolHookContext(),
        )
        ws = WorkspacePayload(
            task_constraints={"task": "dag-r1", "supplements": {}},  # type: ignore[arg-type]
            known_information={},
            explored_directions={},
            remaining_directions={},
        )
        good_args, _ = reg.prepare(
            "submit_trace_result",
            json.dumps(
                {
                    "matched_relay_ids": [r_cd],
                    "edge_attachments": [{"child_relay_id": r_cd, "parent_relay_ids": [r_bc], "edge_type": "continue"}],
                }
            ),
            ws,
        )
        res_good = await reg.execute("submit_trace_result", good_args, hook_context=ToolHookContext())
        assert res_good.result.status == "succeeded" and decision.submitted is True
        with pytest.raises(ModelActionRejected):
            reg.prepare("submit_trace_result", '{"title": null}', ws)
        assert decision.submitted is False and decision.edges == []
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_scenario7_merge_events_temporal_replayer_and_migration_003_idempotency(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """场景 7：merge_events 保留边并重算深度 + 003 迁移 2× 幂等 + Temporal 分支运行历史 Replayer 回放。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 7, 9, 0, 0, tzinfo=timezone.utc)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="主事件起点", created_at=t0)
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="主事件分支", created_at=t0 + timedelta(minutes=5))
    r_cd = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="子事件起点", created_at=t0 + timedelta(minutes=15))
    r_de = await _insert_relay(isolated_mysql, from_emp="D", to_emp="E", summary="子事件延续", created_at=t0 + timedelta(minutes=25))
    r_ef = await _insert_relay(isolated_mysql, from_emp="E", to_emp="F", summary="无桥孤立事件", created_at=t0 + timedelta(minutes=30))
    tgt_holder: dict[str, str] = {}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            user_text = _last_user_text(messages)
            if "目标合并原子测试" in user_text or tgt_holder.get("src_id", "NONE") in user_text:
                if _tool_call_count(messages, "inspect_employee_window") == 0:
                    return make_tool_call_completion("inspect_employee_window", {"employee_id": "D", "limit": 20})
                if _tool_call_count(messages, "submit_trace_result") == 0:
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_de],
                            "merge_target_event_id": tgt_holder["tgt_id"],
                            "edge_attachments": [
                                {"child_relay_id": r_de, "parent_relay_ids": [r_cd], "edge_type": "continue"},
                                {"child_relay_id": r_cd, "parent_relay_ids": [r_bc], "edge_type": "continue"},
                            ],
                        },
                    )
                return make_finish_completion("done")
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
            if _tool_call_count(messages, "submit_trace_result") == 0:
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_ab, r_bc],
                        "title": "Temporal 分支事件",
                        "edge_attachments": [{"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "branch"}],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(25)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        # 1a. 无桥 merge_events(AB, EF) 无论是 bridge_edges=None 还是 [] 均必须拒绝且零脏数据
        e_ab = await stack["event_svc"].create_event(
            title="AB 事件",
            summary="A->B",
            items=[EventItemInput(r_ab)],
        )
        e_ef = await stack["event_svc"].create_event(
            title="EF 孤立事件",
            summary="E->F",
            items=[EventItemInput(r_ef)],
        )
        for bad_bridges in (None, []):
            with pytest.raises(InvalidInputError):
                await stack["event_svc"].merge_events(
                    source_event_id=e_ef.event.event_id,
                    target_event_id=e_ab.event.event_id,
                    source_expected_version=e_ef.event.version,
                    target_expected_version=e_ab.event.version,
                    bridge_edges=bad_bridges,
                )
            assert (await stack["event_svc"].get_event(e_ef.event.event_id)).status == "open"
            assert {it.relay_id for it in await stack["event_svc"].list_event_items(e_ab.event.event_id)} == {r_ab}

        # 1b. 逆时间序 merge_events（较早源 AB 并入较晚目标 BC），显式桥与 legacy 桥均须成功
        e_bc_late = await stack["event_svc"].create_event(
            title="BC 较晚事件",
            summary="B->C",
            items=[EventItemInput(r_bc)],
        )
        rev_merged_tgt, rev_merged_src = await stack["event_svc"].merge_events(
            source_event_id=e_ab.event.event_id,
            target_event_id=e_bc_late.event.event_id,
            source_expected_version=e_ab.event.version,
            target_expected_version=e_bc_late.event.version,
            bridge_edges=None,
        )
        assert rev_merged_src.status == "merged"
        assert await _sql_item_depths(isolated_mysql, rev_merged_tgt.event_id) == {r_ab: 0, r_bc: 1}
        assert (await stack["event_svc"].get_event_topology(rev_merged_tgt.event_id)).root_relay_ids == (r_ab,)

        # 1c. 清理后测试原子 extend + merge_target_event_id（含 extra_items 单事务合并）
        async with isolated_mysql.transaction() as cur:
            await cur.execute("DELETE FROM wisp_event_edges")
            await cur.execute("DELETE FROM wisp_event_items")
            await cur.execute("DELETE FROM wisp_events")

        e_tgt_atomic = await stack["event_svc"].create_event(
            title="主事件",
            summary="A->B->C",
            items=[EventItemInput(r_ab), EventItemInput(r_bc)],
            edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="branch")],
        )
        e_src_atomic = await stack["event_svc"].create_event(
            title="待合并源事件",
            summary="C->D",
            items=[EventItemInput(r_cd)],
        )
        tgt_holder["tgt_id"] = e_tgt_atomic.event.event_id
        tgt_holder["src_id"] = e_src_atomic.event.event_id
        atomic_out = await stack["miner"].sweep_or_extend_event(
            SweepOrExtendEventInput(
                run_id="dag-s7-atomic-merge",
                event_id=e_src_atomic.event.event_id,
                cutoff_at_iso=(t0 + timedelta(hours=1)).isoformat(),
                decision=VerifyStagingEventOutput(
                    event_id=e_src_atomic.event.event_id,
                    decision="still_open",
                    root_confirmed=False,
                    leaf_all_clear=False,
                    reason="still_open",
                    initial_status="open",
                    activity_watermark_iso=(t0 + timedelta(hours=1)).isoformat(),
                    next_check_after_iso=(t0 + timedelta(hours=25)).isoformat(),
                ),
                remaining_frozen_ids=[r_de],
                options=RelayMinerRunOptions(cutoff_at_iso=(t0 + timedelta(hours=1)).isoformat(), stage2_enabled=False),
            )
        )
        assert atomic_out.action == "merged" and atomic_out.final_status == "merged"
        assert (await stack["event_svc"].get_event(e_src_atomic.event.event_id)).status == "merged"
        assert await _sql_item_depths(isolated_mysql, e_tgt_atomic.event.event_id) == {r_ab: 0, r_bc: 1, r_cd: 2, r_de: 3}
        assert {(p, c, et) for p, c, et, _lb, _nid, _r in await _sql_edges(isolated_mysql, e_tgt_atomic.event.event_id)} == {
            (r_ab, r_bc, "branch"),
            (r_bc, r_cd, "continue"),
            (r_cd, r_de, "continue"),
        }

        # 清理后执行原有 merge_events（显式桥边）回归断言
        async with isolated_mysql.transaction() as cur:
            await cur.execute("DELETE FROM wisp_event_edges")
            await cur.execute("DELETE FROM wisp_event_items")
            await cur.execute("DELETE FROM wisp_events")

        # 1d. merge_events 保留源/目标全部边并重算整图深度
        e_tgt = await stack["event_svc"].create_event(
            title="主事件",
            summary="A->B->C",
            items=[EventItemInput(r_ab), EventItemInput(r_bc)],
            edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="branch")],
        )
        e_src = await stack["event_svc"].create_event(
            title="子事件",
            summary="C->D->E",
            items=[EventItemInput(r_cd), EventItemInput(r_de)],
            edges=[EventEdgeInput(parent_relay_id=r_cd, child_relay_id=r_de, edge_type="continue")],
        )
        merged_tgt, merged_src = await stack["event_svc"].merge_events(
            source_event_id=e_src.event.event_id,
            target_event_id=e_tgt.event.event_id,
            source_expected_version=e_src.event.version,
            target_expected_version=e_tgt.event.version,
            bridge_edges=[EventEdgeInput(parent_relay_id=r_bc, child_relay_id=r_cd, edge_type="continue")],
        )
        assert merged_src.status == "merged"
        assert merged_tgt.root_employee_ids == ("A",)
        assert merged_tgt.leaf_employee_ids == ("E",)
        merged_depths = await _sql_item_depths(isolated_mysql, merged_tgt.event_id)
        assert merged_depths == {r_ab: 0, r_bc: 1, r_cd: 2, r_de: 3}
        merged_edge_pairs = {(p, c, et) for p, c, et, _lb, _nid, _r in await _sql_edges(isolated_mysql, merged_tgt.event_id)}
        assert merged_edge_pairs == {
            (r_ab, r_bc, "branch"),
            (r_bc, r_cd, "continue"),
            (r_cd, r_de, "continue"),
        }

        # 2. 003-add-event-edges.sql 连续执行 2 次幂等无报错
        mig_003 = (PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations" / "003-add-event-edges.sql").read_text(
            encoding="utf-8"
        )
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                for _ in range(2):
                    await cur.execute(mig_003)
                await cur.execute("SHOW TABLES")
                assert len(await cur.fetchall()) == 16

        # 3. Temporal time-skipping 真实分支运行 + 退出环境后 Replayer 离线确定性回放
        queue_name = f"wisp-dag-test-{uuid.uuid4().hex[:8]}"
        activities = RelayMinerActivities(stack["miner"]).all_activities()
        # 先重置事件表避免前序合并事件触发额外 verify 轮次，保证回放聚焦分支建图运行
        async with isolated_mysql.transaction() as cur:
            await cur.execute("DELETE FROM wisp_event_edges")
            await cur.execute("DELETE FROM wisp_event_items")
            await cur.execute("DELETE FROM wisp_events")
            await cur.execute("DELETE FROM wisp_relays WHERE relay_id NOT IN (%s, %s)", (r_ab, r_bc))

        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue=queue_name,
                workflows=[RelayMiningWorkflow],
                activities=activities,
            ):
                handle = await env.client.start_workflow(
                    WORKFLOW_NAME,
                    RelayMiningWorkflowInput(
                        run_id="dag-temporal-run",
                        options=RelayMinerRunOptions(
                            cutoff_at_iso=(t0 + timedelta(hours=2)).isoformat(),
                            stage2_enabled=False,
                            max_events_per_run=1,
                        ),
                    ),
                    id=f"dag-wf-{uuid.uuid4().hex[:8]}",
                    task_queue=queue_name,
                )
                summary = await handle.result()
                created = summary["created_event_ids"] if isinstance(summary, dict) else summary.created_event_ids
                assert len(created) == 1
                history = await handle.fetch_history()

        replayer = Replayer(workflows=[RelayMiningWorkflow])
        await replayer.replay_workflow(history, raise_on_replay_failure=True)
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_rework2_reason_streaming_full_file_over_200_artifacts_and_fail_closed(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #2 项 1：>72KB 偏移敏感原文、>200 份原件分页与文件缺失 fail-closed 防线（Service + AgentRuntime 双层）。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 8, 9, 0, 0, tzinfo=timezone.utc)
    cutoff = t0 + timedelta(hours=1)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="发起", created_at=t0)
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="续接", created_at=t0 + timedelta(minutes=10))
    r_cd = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="下游", created_at=t0 + timedelta(minutes=20))

    secret_tail_17 = "十七字绝密合成原文片段一二三四五六七"
    large_payload = ("填充" * 12000) + "\n" + secret_tail_17
    assert len(("填充" * 12000).encode("utf-8")) == 72000
    earliest_short = "最早五字密"

    phase = {"mode": "tail", "step": 0}
    seen_texts: list[str] = []
    seen_tools: list[set[str]] = []
    feedbacks: list[str] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            seen_tools.append(names)
            for msg in messages:
                seen_texts.append(str(msg.get("content") or ""))
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
            if phase["step"] == 0:
                phase["step"] = 1
                bad_reason = (
                    f"依据{secret_tail_17}" if phase["mode"] == "tail" else f"依据{earliest_short}转交"
                )
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "edge_attachments": [
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue", "reason": bad_reason}
                        ],
                    },
                )
            feedbacks.append(_last_tool_text(messages))
            if phase["step"] == 1:
                phase["step"] = 2
                safe_reason = "合规脱敏续接" if phase["mode"] != "missing" else ""
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "edge_attachments": [
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue", "reason": safe_reason}
                        ],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        ev_svc: EventService = stack["event_svc"]
        art_svc: ArtifactService = stack["art_svc"]

        # 1. 上传 >72KB 敏感文本 + 最早 5 字短文本 + 201 份更新无关文本（总计 203 份，最早两份均在 LIMIT 200 外）
        await art_svc.upload_artifact(
            "B",
            filename="earliest-short.txt",
            content_bytes=earliest_short.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        await art_svc.upload_artifact(
            "B",
            filename="large-tail-secret.txt",
            content_bytes=large_payload.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        for i in range(201):
            await art_svc.upload_artifact(
                "B",
                filename=f"filler-{i:03d}.txt",
                content_bytes=f"无关日常填充文本编号{i:03d}".encode("utf-8"),
                mime_type="text/plain",
                sensitivity_level="unclassified",
            )

        # 1a. Service 层直测拦截 >72KB 尾部与 LIMIT 200 之外最早短文本
        for bad_reason in (f"依据{secret_tail_17}", f"依据{earliest_short}转交"):
            with pytest.raises(InvalidInputError):
                await ev_svc.create_event(
                    title="防泄截断直测",
                    summary="应拒绝",
                    items=[EventItemInput(r_ab), EventItemInput(r_bc)],
                    edges=[EventEdgeInput(parent_relay_id=r_ab, child_relay_id=r_bc, edge_type="continue", reason=bad_reason)],
                )
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM wisp_events")
                assert (await cur.fetchone())[0] == 0

        # 1b. 真实 AgentRuntime 路径拦截 >72KB 尾部（dry_run）与最早 5 字短文本（dry_run），均当轮纠偏成功且零原件暴露
        base_ev = await ev_svc.create_event(
            title="基准事件",
            summary="A->B",
            items=[EventItemInput(relay_id=r_ab, role_in_event="root_seed")],
        )
        verdict = VerifyStagingEventOutput(
            event_id=base_ev.event.event_id,
            decision="still_open",
            root_confirmed=False,
            leaf_all_clear=False,
            reason="still_open",
            initial_status="open",
            activity_watermark_iso=cutoff.isoformat(),
            next_check_after_iso=(cutoff + timedelta(hours=24)).isoformat(),
        )
        for mode_name in ("tail", "earliest"):
            phase["mode"] = mode_name
            phase["step"] = 0
            out = await stack["miner"].sweep_or_extend_event(
                SweepOrExtendEventInput(
                    run_id=f"rw2-r1-{mode_name}",
                    event_id=base_ev.event.event_id,
                    cutoff_at_iso=cutoff.isoformat(),
                    decision=verdict,
                    remaining_frozen_ids=[r_bc],
                    options=RelayMinerRunOptions(cutoff_at_iso=cutoff.isoformat(), stage2_enabled=False, dry_run=True),
                )
            )
            assert out.action == "extended" and phase["step"] == 2
        for tset in seen_tools:
            assert "inspect_artifact" not in tset
            assert "read_employee_artifact_chunk" not in tset
            assert "list_employee_artifacts" not in tset
        assert all(secret_tail_17 not in txt and earliest_short not in txt for txt in seen_texts)
        assert len(feedbacks) >= 2

        # 2. fail-closed：删除其中一份敏感文本物理文件后，携带非空 reason 必须拒绝且不泄露文件名/路径；空 reason 仍放行
        missing_art = await art_svc.upload_artifact(
            "B",
            filename="missing-secret-file.txt",
            content_bytes="无法核验的敏感内容示例".encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        Path(missing_art.artifact.storage_uri.removeprefix("file://")).unlink()

        with pytest.raises(InvalidInputError) as exc_info:
            await ev_svc.create_event(
                title="无法核验拦截",
                summary="应拒绝",
                items=[EventItemInput(r_bc), EventItemInput(r_cd)],
                edges=[EventEdgeInput(parent_relay_id=r_bc, child_relay_id=r_cd, edge_type="continue", reason="合规说明")],
            )
        assert "missing-secret-file.txt" not in str(exc_info.value)
        assert str(tmp_path) not in str(exc_info.value)

        phase["mode"] = "missing"
        phase["step"] = 0
        out_missing = await stack["miner"].sweep_or_extend_event(
            SweepOrExtendEventInput(
                run_id="rw2-r1-missing",
                event_id=base_ev.event.event_id,
                cutoff_at_iso=cutoff.isoformat(),
                decision=verdict,
                remaining_frozen_ids=[r_bc],
                options=RelayMinerRunOptions(cutoff_at_iso=cutoff.isoformat(), stage2_enabled=False),
            )
        )
        assert out_missing.action == "extended"
        assert "missing-secret-file.txt" not in feedbacks[-1]
        assert str(tmp_path) not in feedbacks[-1]
        assert await _sql_edges(isolated_mysql, base_ev.event.event_id)
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_rework2_sweep_rejects_merge_and_empty_matched_rejects_edges(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #2 项 2：sweep 提交期即拒绝 merge_target_event_id；extend/sweep 零新增拒绝孤立 edge_attachments；保 R1 撤销。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 9, 9, 0, 0, tzinfo=timezone.utc)
    cutoff = t0 + timedelta(hours=1)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="源事件", created_at=t0)
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="尾项", created_at=t0 + timedelta(minutes=10))
    r_cd = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="目标事件", created_at=t0 + timedelta(minutes=20))

    target_holder: dict[str, str] = {}
    step = {"n": 0}
    feedbacks: list[str] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
            if step["n"] == 0:
                step["n"] = 1
                # Attempt 1：sweep 填写 merge_target_event_id -> 提交期即 correctable 拒绝
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "merge_target_event_id": target_holder["id"],
                        "edge_attachments": [
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"},
                            {"child_relay_id": r_cd, "parent_relay_ids": [r_bc], "edge_type": "continue"},
                        ],
                    },
                )
            feedbacks.append(_last_tool_text(messages))
            if step["n"] == 1:
                step["n"] = 2
                # Attempt 2：matched=[] 无合并却提交孤立 edge_attachments -> 提交期即 correctable 拒绝
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [],
                        "edge_attachments": [
                            {"child_relay_id": r_ab, "parent_relay_ids": [r_ab], "edge_type": "continue"}
                        ],
                    },
                )
            if step["n"] == 2:
                step["n"] = 3
                # Attempt 3：当轮纠正移除 merge_target 与 BC->CD -> 成功并归档 done
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "edge_attachments": [
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"}
                        ],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(20)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        ev_svc: EventService = stack["event_svc"]
        src_ev = await ev_svc.create_event(
            title="待收尾源事件",
            summary="A->B",
            items=[EventItemInput(relay_id=r_ab, role_in_event="root_seed")],
        )
        tgt_ev = await ev_svc.create_event(
            title="另一活跃目标事件",
            summary="C->D",
            items=[EventItemInput(relay_id=r_cd, role_in_event="root_seed")],
        )
        target_holder["id"] = tgt_ev.event.event_id

        verdict = VerifyStagingEventOutput(
            event_id=src_ev.event.event_id,
            decision="confirmed_done",
            root_confirmed=True,
            leaf_all_clear=True,
            reason="confirmed_done",
            initial_status="open",
            activity_watermark_iso=cutoff.isoformat(),
            next_check_after_iso=(cutoff + timedelta(hours=24)).isoformat(),
            consulted_employee_ids=["A", "B"],
        )
        out = await stack["miner"].sweep_or_extend_event(
            SweepOrExtendEventInput(
                run_id="rw2-r2-sweep",
                event_id=src_ev.event.event_id,
                cutoff_at_iso=cutoff.isoformat(),
                decision=verdict,
                remaining_frozen_ids=[r_bc],
                options=RelayMinerRunOptions(cutoff_at_iso=cutoff.isoformat(), stage2_enabled=False),
            )
        )
        assert out.action == "archived_done" and out.final_status == "done"
        assert step["n"] == 3 and len(feedbacks) >= 2
        assert "不支持" in feedbacks[0] or "sweep" in feedbacks[0]
        assert "matched_relay_ids" in feedbacks[1] or "edge_attachments" in feedbacks[1]

        src_after = await ev_svc.get_event(src_ev.event.event_id)
        tgt_after = await ev_svc.get_event(tgt_ev.event.event_id)
        assert src_after is not None and src_after.status == "done"
        assert tgt_after is not None and tgt_after.status == "open"
        assert {it.relay_id for it in await ev_svc.list_event_items(src_ev.event.event_id)} == {r_ab, r_bc}
        assert {it.relay_id for it in await ev_svc.list_event_items(tgt_ev.event.event_id)} == {r_cd}
        assert [(p, c, et) for p, c, et, _lb, _n, _r in await _sql_edges(isolated_mysql, src_ev.event.event_id)] == [
            (r_ab, r_bc, "continue")
        ]

        # R1 撤销校验（sweep）与 extend 空 matched 孤立边拦截
        src2 = await ev_svc.create_event(
            title="R1 收尾基准",
            summary="A->B",
            items=[EventItemInput(relay_id=r_ab, role_in_event="root_seed")],
        )
        ws = WorkspacePayload(
            task_constraints={"task": "rw2-r2", "supplements": {}},  # type: ignore[arg-type]
            known_information={},
            explored_directions={},
            remaining_directions={},
        )
        for mode_name in ("sweep", "extend"):
            decision = TraceDecision()
            reg = ToolRegistry(
                build_relay_tracer_tools(
                    mode=mode_name,  # type: ignore[arg-type]
                    cutoff_at=cutoff,
                    default_since=t0 - timedelta(hours=1),
                    default_lookahead_hours=24,
                    allowed_frozen_relay_ids={r_bc},
                    max_trace_nodes=10,
                    max_trace_depth=4,
                    relay_repo=stack["relay_repo"],
                    work_note_service=stack["note_svc"],
                    event_service=ev_svc,
                    decision=decision,
                    seed_relays=await stack["relay_repo"].list_by_ids_for_miner([r_ab]),
                    existing_relays=await stack["relay_repo"].list_by_ids_for_miner([r_ab]),
                    current_event_id=src2.event.event_id,
                    artifact_service=stack["art_svc"],
                )
            )
            await reg.execute(
                "inspect_employee_window",
                reg.entries["inspect_employee_window"].arguments_model(employee_id="B"),
                hook_context=ToolHookContext(),
            )
            if mode_name == "sweep":
                good, _ = reg.prepare(
                    "submit_trace_result",
                    json.dumps(
                        {
                            "matched_relay_ids": [r_bc],
                            "edge_attachments": [{"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"}],
                        }
                    ),
                    ws,
                )
                assert (await reg.execute("submit_trace_result", good, hook_context=ToolHookContext())).result.status == "succeeded"
                assert decision.submitted is True
                bad_merge, _ = reg.prepare(
                    "submit_trace_result",
                    json.dumps({"matched_relay_ids": [r_bc], "merge_target_event_id": tgt_ev.event.event_id}),
                    ws,
                )
                res_bad = await reg.execute("submit_trace_result", bad_merge, hook_context=ToolHookContext())
                assert res_bad.result.status == "failed" and res_bad.result.failure_mode == "correctable"
                assert decision.submitted is False and decision.edges == []
            else:
                bad_empty, _ = reg.prepare(
                    "submit_trace_result",
                    json.dumps(
                        {
                            "matched_relay_ids": [],
                            "edge_attachments": [{"child_relay_id": r_ab, "parent_relay_ids": [r_ab], "edge_type": "continue"}],
                        }
                    ),
                    ws,
                )
                res_empty = await reg.execute("submit_trace_result", bad_empty, hook_context=ToolHookContext())
                assert res_empty.result.status == "failed" and res_empty.result.failure_mode == "correctable"
                assert decision.submitted is False
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_rework2_extend_merge_retry_idempotency_preserves_claimed_and_provenance(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #2 项 3：extend 合并带 extra_items 重试快路精确恢复 claimed 与 remaining，并保留源事件溯源。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime(2026, 7, 10, 9, 0, 0, tzinfo=timezone.utc)
    cutoff = t0 + timedelta(hours=1)
    r_ab = await _insert_relay(isolated_mysql, from_emp="A", to_emp="B", summary="源 AB", created_at=t0)
    r_bc = await _insert_relay(isolated_mysql, from_emp="B", to_emp="C", summary="中间 BC", created_at=t0 + timedelta(minutes=10))
    r_cd = await _insert_relay(isolated_mysql, from_emp="C", to_emp="D", summary="目标 CD", created_at=t0 + timedelta(minutes=20))
    r_other = await _insert_relay(isolated_mysql, from_emp="E", to_emp="F", summary="无关 EF", created_at=t0 + timedelta(minutes=25))
    target_holder: dict[str, str] = {}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        names = _tool_names_in(tools)
        if "submit_trace_result" in names:
            if _tool_call_count(messages, "inspect_employee_window") == 0:
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "B", "limit": 20})
            if _tool_call_count(messages, "submit_trace_result") == 0:
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_bc],
                        "merge_target_event_id": target_holder["id"],
                        "edge_attachments": [
                            {"child_relay_id": r_bc, "parent_relay_ids": [r_ab], "edge_type": "continue"},
                            {"child_relay_id": r_cd, "parent_relay_ids": [r_bc], "edge_type": "continue"},
                        ],
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(10)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        ev_svc: EventService = stack["event_svc"]
        src_ev = await ev_svc.create_event(
            title="源 AB",
            summary="A->B",
            items=[EventItemInput(relay_id=r_ab, role_in_event="root_seed")],
        )
        tgt_ev = await ev_svc.create_event(
            title="目标 CD",
            summary="C->D",
            items=[EventItemInput(relay_id=r_cd, role_in_event="root_seed")],
        )
        target_holder["id"] = tgt_ev.event.event_id
        req = SweepOrExtendEventInput(
            run_id="rw2-r3-merge",
            event_id=src_ev.event.event_id,
            cutoff_at_iso=cutoff.isoformat(),
            decision=VerifyStagingEventOutput(
                event_id=src_ev.event.event_id,
                decision="still_open",
                root_confirmed=False,
                leaf_all_clear=False,
                reason="still_open",
                initial_status="open",
                activity_watermark_iso=cutoff.isoformat(),
                next_check_after_iso=(cutoff + timedelta(hours=24)).isoformat(),
            ),
            remaining_frozen_ids=[r_bc, r_other],
            options=RelayMinerRunOptions(cutoff_at_iso=cutoff.isoformat(), stage2_enabled=False),
        )

        # Run 1：首次原子 extend+merge
        out1 = await stack["miner"].sweep_or_extend_event(req)
        assert out1.action == "merged" and out1.final_status == "merged"
        assert out1.claimed_relay_ids == [r_bc]
        assert out1.remaining_frozen_ids == [r_other]
        assert out1.merged_into_event_id == tgt_ev.event.event_id

        tgt_after_1 = await ev_svc.get_event(tgt_ev.event.event_id)
        assert tgt_after_1 is not None
        assert {it.relay_id for it in await ev_svc.list_event_items(src_ev.event.event_id)} == {r_ab}
        assert await _sql_item_depths(isolated_mysql, tgt_ev.event.event_id) == {r_ab: 0, r_bc: 1, r_cd: 2}
        assert {(p, c, et) for p, c, et, _lb, _n, _r in await _sql_edges(isolated_mysql, tgt_ev.event.event_id)} == {
            (r_ab, r_bc, "continue"),
            (r_bc, r_cd, "continue"),
        }

        # Run 2：完全相同 SweepOrExtendEventInput 重跑（走空模型零 LLM 调用快路）
        empty_provider = FakeChatProvider([])
        stack2 = _build_stack(isolated_mysql, tmp_path / "retry", empty_provider)
        try:
            out2 = await stack2["miner"].sweep_or_extend_event(req)
            assert out2.action == "merged" and out2.final_status == "merged"
            assert out2.claimed_relay_ids == [r_bc]
            assert out2.remaining_frozen_ids == [r_other]
            assert out2.merged_into_event_id == tgt_ev.event.event_id
            assert empty_provider.calls == []
        finally:
            await stack2["manager"].close()

        # 确认源溯源与目标版本/边表完全不变
        assert {it.relay_id for it in await ev_svc.list_event_items(src_ev.event.event_id)} == {r_ab}
        tgt_after_2 = await ev_svc.get_event(tgt_ev.event.event_id)
        assert tgt_after_2 is not None and tgt_after_2.version == tgt_after_1.version
        assert len(await _sql_edges(isolated_mysql, tgt_ev.event.event_id)) == 2
    finally:
        await stack["manager"].close()
