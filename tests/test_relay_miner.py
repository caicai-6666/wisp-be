"""T-021 综合验收与 REWORK #1 回归：配置/沙箱/零图写入、真实根叶问询门禁、全量分页/cutoff、服务端 BFS、跨块脱敏与 Temporal 故障注入。"""

from __future__ import annotations

import ast
import asyncio
import base64
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from agent_core import ToolRegistry
from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from app.agent.relay_miner import (
    FREEZE_SNAPSHOT_ACTIVITY,
    FreezeSnapshotInput,
    FreezeSnapshotOutput,
    MINE_NEXT_NEW_EVENT_ACTIVITY,
    MineNextNewEventInput,
    MineNextNewEventOutput,
    RelayMinerActivities,
    RelayMinerRunOptions,
    RelayMinerService,
    RelayMiningWorkflow,
    RelayMiningWorkflowInput,
    SWEEP_OR_EXTEND_EVENT_ACTIVITY,
    SweepOrExtendEventInput,
    SweepOrExtendEventOutput,
    TracerIncompleteError,
    VERIFY_STAGING_EVENT_ACTIVITY,
    VerifyStagingEventInput,
    VerifyStagingEventOutput,
)
from app.agent.relay_miner.activities import _run_redacted_activity
from app.agent.relay_miner.runtime import build_event_idempotency_key
from app.agent.relay_miner.tool import (
    ClosureVerdict,
    FrozenAvatarPool,
    Stage2Submission,
    TraceDecision,
    build_closure_verifier_tools,
    build_global_miner_tools,
    build_guidance_idempotency_key,
    build_relay_tracer_tools,
    build_stage2_investigator_tools,
)
from app.agent.relay_miner.tool.tracer_tools import InspectEmployeeWindowArguments, SubmitTraceResultArguments
from app.agent.wisp import WispAgentManager
from app.cli import main as cli_main
from app.config import PROJECT_ROOT, RelayMinerSettings, Settings, load_relay_miner_settings
from app.config.app import AppSettings
from app.config.database import MySQLSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.model import ConflictError, EventItemInput, new_uuid_v4, to_mysql_utc_naive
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
from app.tool.common import validate_tool_definitions
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)


def _dummy_mysql_settings() -> MySQLSettings:
    return MySQLSettings(
        host="127.0.0.1",
        port=10306,
        database="wisp_unused",
        user="wisp",
        password="unused-password",
    )


def _make_settings(tmp_path: Path, *, max_active: int = 5) -> Settings:
    return Settings(
        app=AppSettings(env="test", data_dir=tmp_path / "data"),
        mysql=_dummy_mysql_settings(),
        wisp=WispPolicySettings(guidance_max_active=max_active),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hy_memory"),
        llm=LLMSettings(),
        relay_miner=RelayMinerSettings(),
    )


async def _seed_employees(mysql: MySQLResource, extra_ids: tuple[str, ...] = ()) -> dict[str, Any]:
    emp_repo = EmployeeRepository(mysql)
    result: dict[str, Any] = {}
    base = [
        ("alice", "Alice", "交付部", "项目经理"),
        ("bob", "Bob", "研发部", "后端负责人"),
        ("carol", "Carol", "财务部", "审批专员"),
    ]
    for eid in extra_ids:
        base.append((eid, f"Emp-{eid}", "测试部", "成员"))
    for eid, name, dept, title in base:
        result[eid] = await emp_repo.create(
            employee_id=eid,
            display_name=name,
            auth_subject=f"pin|{eid}",
            wisp_tree_id=f"wisp-tree-{eid}",
            department=dept,
            title=title,
        )
    return result


def _build_stack(
    mysql: MySQLResource,
    tmp_path: Path,
    chat_provider: FakeChatProvider,
    *,
    heartbeat_interval_seconds: float = 15.0,
) -> dict[str, Any]:
    settings = _make_settings(tmp_path)
    emp_repo = EmployeeRepository(mysql)
    art_repo = ArtifactRepository(mysql)
    note_repo = WorkNoteRepository(mysql)
    relay_repo = RelayRepository(mysql, max_hops=settings.wisp.max_hops)
    guidance_repo = GuidanceNoteRepository(mysql, max_active=settings.wisp.guidance_max_active)
    event_repo = EventRepository(mysql)

    art_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    note_svc = WorkNoteService(note_repo, artifact_service=art_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=art_svc)
    guidance_svc = GuidanceNoteService(guidance_repo)
    event_svc = EventService(event_repo)

    fake_hy = FakeHyMemoryClient()
    manager = WispAgentManager(
        settings=settings,
        mysql=mysql,
        employee_repo=emp_repo,
        work_note_service=note_svc,
        artifact_service=art_svc,
        relay_service=relay_svc,
        guidance_service=guidance_svc,
        relay_repo=relay_repo,
        chat_provider=chat_provider,
        hy_memory_client_factory=make_fake_hy_memory_factory(fake_hy),
    )
    manager.start()
    miner = RelayMinerService(
        wisp_manager=manager,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=note_svc,
        artifact_service=art_svc,
        guidance_service=guidance_svc,
        event_service=event_svc,
        guidance_max_active=settings.wisp.guidance_max_active,
        heartbeat_interval_seconds=heartbeat_interval_seconds,
    )
    return {
        "settings": settings,
        "emp_repo": emp_repo,
        "art_repo": art_repo,
        "note_repo": note_repo,
        "relay_repo": relay_repo,
        "guidance_repo": guidance_repo,
        "event_repo": event_repo,
        "art_svc": art_svc,
        "note_svc": note_svc,
        "relay_svc": relay_svc,
        "guidance_svc": guidance_svc,
        "event_svc": event_svc,
        "manager": manager,
        "miner": miner,
    }


async def _insert_relay_with_time(
    mysql: MySQLResource,
    *,
    relay_id: str | None = None,
    correlation_id: str | None = None,
    parent_relay_id: str | None = None,
    from_employee_id: str,
    to_employee_id: str,
    intent: str = "ask",
    hop_count: int = 1,
    status: str = "waiting_reply",
    summary: str,
    reply_summary: str | None = None,
    created_at: datetime,
) -> str:
    rid = relay_id or new_uuid_v4()
    corr = correlation_id or new_uuid_v4()
    ts = to_mysql_utc_naive(created_at)
    async with mysql.transaction() as cur:
        await cur.execute(
            "INSERT INTO wisp_relays ("
            "relay_id, correlation_id, parent_relay_id, from_employee_id, to_employee_id, "
            "intent, hop_count, no_reply_needed, status, summary, expected_items_json, "
            "reply_summary, cited_note_ids_json, owner_notified_at, voice_reminded_at, "
            "version, created_at, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, '[]', %s, '[]', NULL, NULL, 1, %s, %s)",
            (
                rid,
                corr,
                parent_relay_id,
                from_employee_id,
                to_employee_id,
                intent,
                hop_count,
                1 if intent == "notify" else 0,
                status,
                summary,
                reply_summary,
                ts,
                ts,
            ),
        )
    return rid


def _last_tool_payload(messages: list[dict[str, Any]]) -> str:
    for msg in reversed(messages):
        if msg.get("role") == "tool":
            return str(msg.get("content") or "")
    return ""


def _last_user_text(messages: list[dict[str, Any]]) -> str:
    for msg in reversed(messages):
        if msg.get("role") == "user":
            content = msg.get("content")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return "\n".join(str(p.get("text") or "") for p in content if isinstance(p, dict))
    return ""


def _tool_names_in(tools: list[dict[str, Any]] | None) -> set[str]:
    return {str((t.get("function") or {}).get("name") or "") for t in (tools or [])}


def _called_tool_counts(messages: list[dict[str, Any]]) -> dict[str, int]:
    id_to_name: dict[str, str] = {}
    for msg in messages:
        if msg.get("role") == "assistant":
            for tc in msg.get("tool_calls") or []:
                cid = str(tc.get("id") or "")
                fn_name = str((tc.get("function") or {}).get("name") or "")
                if cid and fn_name:
                    id_to_name[cid] = fn_name
    counts: dict[str, int] = {}
    for msg in messages:
        if msg.get("role") == "tool":
            name = id_to_name.get(str(msg.get("tool_call_id") or ""))
            if name:
                counts[name] = counts.get(name, 0) + 1
    return counts


def _has_tool_result(messages: list[dict[str, Any]], tool_name: str) -> bool:
    return _called_tool_counts(messages).get(tool_name, 0) > 0


def _decode_temporal_history_all_strings(history: Any) -> str:
    """递归 base64 解码 Temporal history JSON 中全部 payload.data 与 failure 文本。"""
    raw_obj = json.loads(history.to_json())
    decoded_parts: list[str] = [json.dumps(raw_obj, ensure_ascii=False)]

    def _walk(node: Any) -> None:
        if isinstance(node, dict):
            if "data" in node and isinstance(node["data"], str):
                try:
                    decoded_parts.append(base64.b64decode(node["data"]).decode("utf-8", errors="ignore"))
                except Exception:
                    pass
            for v in node.values():
                _walk(v)
        elif isinstance(node, list):
            for item in node:
                _walk(item)

    _walk(raw_obj)
    return "\n".join(decoded_parts)


def test_relay_miner_config_sandbox_ast_zero_neo4j_and_tool_schemas(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """校验 RELAY_MINER_* 硬上限配置、workflow/contracts 沙箱零宿主导入、零 Neo4j 依赖及全工具 Schema。"""
    for key in (
        "RELAY_MINER_ENABLED",
        "RELAY_MINER_INTERVAL_SECONDS",
        "RELAY_MINER_FRESH_GRACE_MINUTES",
        "RELAY_MINER_LOOKAHEAD_HOURS",
        "RELAY_MINER_MAX_EVENTS_PER_RUN",
        "RELAY_MINER_MAX_TRACE_NODES",
        "RELAY_MINER_MAX_TRACE_DEPTH",
        "RELAY_MINER_STAGE2_ENABLED",
        "RELAY_MINER_CLOSURE_CHECK_COOLDOWN_HOURS",
    ):
        monkeypatch.delenv(key, raising=False)

    empty_env = tmp_path / ".env"
    empty_env.write_text("", encoding="utf-8")
    defaults = load_relay_miner_settings(empty_env)
    assert defaults.enabled is False
    assert defaults.interval_seconds == 1800
    assert defaults.fresh_grace_minutes == 0
    assert defaults.lookahead_hours == 72
    assert defaults.max_events_per_run == 10
    assert defaults.max_trace_nodes == 20
    assert defaults.max_trace_depth == 6
    assert defaults.stage2_enabled is True
    assert defaults.closure_check_cooldown_hours == 24

    # 验证 20 节点 / 6 跳硬上限在配置层即拦截。
    for bad_line in ("RELAY_MINER_MAX_TRACE_NODES=21\n", "RELAY_MINER_MAX_TRACE_DEPTH=7\n", "RELAY_MINER_ENABLED=bad\n"):
        bad_env = tmp_path / f"bad_{abs(hash(bad_line))}.env"
        bad_env.write_text(bad_line, encoding="utf-8")
        with pytest.raises(ValueError):
            load_relay_miner_settings(bad_env)

    # AST 核验 workflow.py 与 contracts.py 严格无宿主/I/O/Neo4j 导入。
    pkg_root = PROJECT_ROOT / "app" / "agent" / "relay_miner"
    forbidden_wf_prefixes = ("app.config", "app.infrastructure", "app.repository", "app.service", "neo4j", "pathlib", "os", "io")
    for fname in ("workflow.py", "contracts.py"):
        tree = ast.parse((pkg_root / fname).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_wf_prefixes)
                    assert alias.name not in {"activities", "runtime"}
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert not mod.startswith(forbidden_wf_prefixes)
                assert mod not in {"activities", "runtime"}

    for pyfile in pkg_root.rglob("*.py"):
        text = pyfile.read_text(encoding="utf-8")
        assert "import neo4j" not in text and "from neo4j" not in text

    now = datetime.now(timezone.utc)
    miner_tools = build_global_miner_tools(service=None, options=RelayMinerRunOptions())  # type: ignore[arg-type]
    tracer_tools = build_relay_tracer_tools(
        mode="new_event",
        cutoff_at=now,
        default_since=now - timedelta(hours=1),
        default_lookahead_hours=72,
        allowed_frozen_relay_ids=set(),
        max_trace_nodes=20,
        max_trace_depth=6,
        relay_repo=None,  # type: ignore[arg-type]
        work_note_service=None,  # type: ignore[arg-type]
        event_service=None,  # type: ignore[arg-type]
        decision=TraceDecision(),
    )
    dummy_pool = FrozenAvatarPool(wisp_manager=None, employee_repo=None)  # type: ignore[arg-type]
    closure_tools = build_closure_verifier_tools(
        run_id="r1",
        event_id=new_uuid_v4(),
        dry_run=True,
        avatar_pool=dummy_pool,
        artifact_service=None,  # type: ignore[arg-type]
        guidance_service=None,  # type: ignore[arg-type]
        guidance_max_active=5,
        verdict=ClosureVerdict(),
    )
    stage2_tools = build_stage2_investigator_tools(
        run_id="r1",
        event_id=new_uuid_v4(),
        dry_run=True,
        avatar_pool=dummy_pool,
        artifact_service=None,  # type: ignore[arg-type]
        guidance_service=None,  # type: ignore[arg-type]
        guidance_max_active=5,
        submission=Stage2Submission(),
    )
    for group in (miner_tools, tracer_tools, closure_tools, stage2_tools):
        validate_tool_definitions([t.definition() for t in group])
        reg = ToolRegistry(list(group))
        assert len(reg.definitions()) == len(group)


@pytest.mark.asyncio
async def test_finding1_archive_requires_real_root_leaf_consult_and_sweep_submit(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 反例 1：无问询/仅叶伪报/直接伪造 consulted=[] 均拒归档；收尾 tracer 未提交严禁归档 done。"""
    await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=4)
    r_old = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="发版审批确认",
        created_at=base_time,
    )
    r_tail = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="alice",
        intent="notify",
        status="closed",
        summary="发版完成通知",
        created_at=base_time + timedelta(minutes=20),
    )

    scenario = {"mode": "skip_consult"}
    rejected_msgs: list[str] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "consult_employee_avatar" not in tool_names and "read_owner_work_notes" in tool_names:
            return make_finish_completion("已完成确认，无阻塞。")

        if "submit_closure_verdict" in tool_names:
            counts = _called_tool_counts(messages)
            if scenario["mode"] == "skip_consult":
                if counts.get("submit_closure_verdict", 0) == 0:
                    return make_tool_call_completion(
                        "submit_closure_verdict",
                        {"decision": "confirmed_done", "root_confirmed": True, "leaf_all_clear": True, "reason": "伪造全确认"},
                    )
                rejected_msgs.append(_last_tool_payload(messages))
                return make_finish_completion("未能归档。")
            if scenario["mode"] == "leaf_only":
                if counts.get("consult_employee_avatar", 0) == 0:
                    return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "完成没？"})
                if counts.get("submit_closure_verdict", 0) == 0:
                    return make_tool_call_completion(
                        "submit_closure_verdict",
                        {"decision": "confirmed_done", "root_confirmed": True, "leaf_all_clear": True, "reason": "仅问叶伪报"},
                    )
                rejected_msgs.append(_last_tool_payload(messages))
                return make_finish_completion("未能归档。")
            if scenario["mode"] == "both_ok":
                if counts.get("consult_employee_avatar", 0) == 0:
                    return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "根确认？"})
                if counts.get("consult_employee_avatar", 0) == 1:
                    return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "叶确认？"})
                if counts.get("submit_closure_verdict", 0) == 0:
                    return make_tool_call_completion(
                        "submit_closure_verdict",
                        {"decision": "confirmed_done", "root_confirmed": True, "leaf_all_clear": True, "reason": "双确认"},
                    )
                return make_finish_completion("核实完成。")

        if "submit_trace_result" in tool_names:
            # 收尾 tracer 故意不调用 submit_trace_result 直接 finish_task
            return make_finish_completion("直接跳过收尾提交。")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(40)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        evt = await stack["event_svc"].create_event(
            title="发版审批",
            summary="初始",
            items=[EventItemInput(relay_id=r_old, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )
        t_cut = (base_time + timedelta(hours=1)).isoformat()
        opts = RelayMinerRunOptions(cutoff_at_iso=t_cut)

        # 1) 完全跳过问询伪报 true/true → 工具层拒绝，保持未提交
        v_skip = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(run_id="f1-a", event_id=evt.event.event_id, cutoff_at_iso=t_cut, options=opts)
        )
        assert v_skip.decision != "confirmed_done"
        assert v_skip.consulted_employee_ids == []
        assert any("必须先成功问询" in m for m in rejected_msgs)

        # 2) 仅问叶节点伪报 true/true → 仍拒绝
        scenario["mode"] = "leaf_only"
        v_leaf = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(run_id="f1-b", event_id=evt.event.event_id, cutoff_at_iso=t_cut, options=opts)
        )
        assert v_leaf.decision != "confirmed_done"
        assert v_leaf.consulted_employee_ids == ["bob"]

        # 3) 直接向 sweep_or_extend_event 伪造 confirmed_done + consulted=[] → 归档端拒绝
        fake_verdict = VerifyStagingEventOutput(
            event_id=evt.event.event_id,
            decision="confirmed_done",
            root_confirmed=True,
            leaf_all_clear=True,
            consulted_employee_ids=[],
        )
        s_reject = await stack["miner"].sweep_or_extend_event(
            SweepOrExtendEventInput(
                run_id="f1-c",
                event_id=evt.event.event_id,
                cutoff_at_iso=t_cut,
                decision=fake_verdict,
                remaining_frozen_ids=[r_tail],
                options=opts,
            )
        )
        assert s_reject.action == "rejected_unverified"
        assert s_reject.final_status == "open"

        # 4) 根/叶都已真实问询确认，但收尾/延长/新链 tracer 未调用 submit_trace_result → 均抛 TracerIncompleteError（禁止静默放行或变孤儿）
        scenario["mode"] = "both_ok"
        v_ok = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(run_id="f1-d", event_id=evt.event.event_id, cutoff_at_iso=t_cut, options=opts)
        )
        assert v_ok.decision == "confirmed_done"
        assert set(v_ok.consulted_employee_ids) == {"alice", "bob"}
        with pytest.raises(TracerIncompleteError):
            await stack["miner"].sweep_or_extend_event(
                SweepOrExtendEventInput(
                    run_id="f1-d",
                    event_id=evt.event.event_id,
                    cutoff_at_iso=t_cut,
                    decision=v_ok,
                    remaining_frozen_ids=[r_tail],
                    options=opts,
                )
            )
        # run_local 遇到 1A sweep 未提交时中止执行，绝不归档 done 且绝不进入 Step 2 将 r_tail 开成孤儿新链
        with pytest.raises(TracerIncompleteError):
            await stack["miner"].run_local(run_id="f1-abort", options=opts)
        reloaded = await stack["event_svc"].get_event(evt.event.event_id)
        assert reloaded is not None and reloaded.status == "open"
        assert await stack["event_svc"].get_claimed_event_for_relay(r_tail) is None

        # 分支 1B 延长未提交与 Step 2 新链未提交同样抛 TracerIncompleteError
        v_open = VerifyStagingEventOutput(
            event_id=evt.event.event_id,
            decision="still_open",
            root_confirmed=False,
            leaf_all_clear=False,
            reason="still_open",
            initial_status="open",
        )
        with pytest.raises(TracerIncompleteError):
            await stack["miner"].sweep_or_extend_event(
                SweepOrExtendEventInput(
                    run_id="f1-ext-fail",
                    event_id=evt.event.event_id,
                    cutoff_at_iso=t_cut,
                    decision=v_open,
                    remaining_frozen_ids=[r_tail],
                    options=opts,
                )
            )
        with pytest.raises(TracerIncompleteError):
            await stack["miner"].mine_next_new_event(
                MineNextNewEventInput(
                    run_id="f1-new-fail",
                    cutoff_at_iso=t_cut,
                    remaining_frozen_ids=[r_tail],
                    options=opts,
                )
            )
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_finding2_full_pagination_cutoff_activity_and_cooldown_bounds(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 反例 2：1001 条未认领全量有序冻结、暂存跨页全量拉取、cutoff 活动截断与缩短冷却立即生效。"""
    await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=10)
    cutoff_time = base_time + timedelta(hours=5)

    # 批量插入 1001 条 <= cutoff_time 的未认领记录（第 1001 条绝不可被旧 LIMIT 1000 丢弃）
    values = []
    for idx in range(1001):
        rid = new_uuid_v4()
        corr = new_uuid_v4()
        ts = to_mysql_utc_naive(base_time + timedelta(seconds=idx))
        values.append((rid, corr, "alice", "bob", "ask", 1, 0, "waiting_reply", f"msg-{idx}", ts, ts))
    async with isolated_mysql.transaction() as cur:
        await cur.executemany(
            "INSERT INTO wisp_relays ("
            "relay_id, correlation_id, parent_relay_id, from_employee_id, to_employee_id, "
            "intent, hop_count, no_reply_needed, status, summary, expected_items_json, "
            "reply_summary, cited_note_ids_json, owner_notified_at, voice_reminded_at, "
            "version, created_at, updated_at"
            ") VALUES (%s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, '[]', NULL, '[]', NULL, NULL, 1, %s, %s)",
            values,
        )

    provider = FakeChatProvider([lambda m, t, i: make_finish_completion("ok") for _ in range(20)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        # 1) 验证键集分页突破 1000 截断，且按 created_at 严格有序
        snap = await stack["miner"].freeze_snapshot(
            FreezeSnapshotInput(run_id="f2-snap", cutoff_at_iso=cutoff_time.isoformat(), options=RelayMinerRunOptions())
        )
        assert len(snap.frozen_relay_ids) == 1001
        assert snap.cutoff_at_iso == cutoff_time.isoformat()

        # 2) 验证暂存事件跨页拉取（page_size=2，创建 5 条暂存）
        seed_ids = [values[i][0] for i in range(5)]
        for i, rid in enumerate(seed_ids):
            await stack["event_svc"].create_event(
                title=f"evt-{i}",
                summary="s",
                items=[EventItemInput(relay_id=rid, role_in_event="root_seed", hop_order=0)],
                status="open",
                stage2_status="skipped",
            )
        all_staging = await stack["event_repo"].list_all_open_staging_events(page_size=2)
        assert len(all_staging) == 5

        # 3) 中途新增活动（cutoff + 1 分钟）：本轮核实水位不得推至未来，下轮 cutoff 覆盖该活动时必须重核
        evt0 = all_staging[0]
        mid_ts = cutoff_time + timedelta(minutes=1)
        await _insert_relay_with_time(
            isolated_mysql,
            from_employee_id="alice",
            to_employee_id="carol",
            summary="核实中途新增动态",
            created_at=mid_ts,
        )
        v_round1 = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(
                run_id="f2-r1",
                event_id=evt0.event_id,
                cutoff_at_iso=cutoff_time.isoformat(),
                options=RelayMinerRunOptions(closure_check_cooldown_hours=24),
            )
        )
        assert v_round1.activity_watermark_iso == cutoff_time.isoformat()
        # 写入缺少 next_check_after 的 closure_check，验证按 last_checked_at + cooldown 计算上限
        await stack["event_svc"].record_closure_check(
            evt0.event_id,
            expected_version=evt0.version,
            next_status="awaiting_closure",
            closure_check={
                "last_checked_at": cutoff_time.isoformat(),
                "root_leaf_activity_watermark": cutoff_time.isoformat(),
            },
        )
        # 无活动、仅 +30s → 缺 next_check_after 仍按 24h 冷却跳过
        v_skip = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(
                run_id="f2-r2",
                event_id=evt0.event_id,
                cutoff_at_iso=(cutoff_time + timedelta(seconds=30)).isoformat(),
                options=RelayMinerRunOptions(closure_check_cooldown_hours=24),
            )
        )
        assert v_skip.decision == "skip_no_activity"

        # 缩短当前 cooldown 至 1h，+2h 时即便旧 next_check_after 更远也应立即过期重核
        evt0_cur = await stack["event_svc"].get_event(evt0.event_id)
        assert evt0_cur is not None
        await stack["event_svc"].record_closure_check(
            evt0.event_id,
            expected_version=evt0_cur.version,
            next_status="awaiting_closure",
            closure_check={
                "last_checked_at": cutoff_time.isoformat(),
                "root_leaf_activity_watermark": (cutoff_time + timedelta(hours=5)).isoformat(),
                "next_check_after": (cutoff_time + timedelta(hours=24)).isoformat(),
            },
        )
        v_short = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(
                run_id="f2-r3",
                event_id=evt0.event_id,
                cutoff_at_iso=(cutoff_time + timedelta(hours=2)).isoformat(),
                options=RelayMinerRunOptions(closure_check_cooldown_hours=1),
            )
        )
        assert v_short.skipped_avatar is False

        # 下轮 cutoff 推过 mid_ts（且无冷却过期）→ 正确探测到中途新增动态并重核
        evt0_cur2 = await stack["event_svc"].get_event(evt0.event_id)
        assert evt0_cur2 is not None
        await stack["event_svc"].record_closure_check(
            evt0.event_id,
            expected_version=evt0_cur2.version,
            next_status="awaiting_closure",
            closure_check={
                "last_checked_at": cutoff_time.isoformat(),
                "root_leaf_activity_watermark": cutoff_time.isoformat(),
                "next_check_after": (cutoff_time + timedelta(hours=24)).isoformat(),
            },
        )
        v_mid = await stack["miner"].verify_staging_event(
            VerifyStagingEventInput(
                run_id="f2-r4",
                event_id=evt0.event_id,
                cutoff_at_iso=(mid_ts + timedelta(seconds=10)).isoformat(),
                options=RelayMinerRunOptions(closure_check_cooldown_hours=24),
            )
        )
        assert v_mid.skipped_avatar is False
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_finding3_server_bounded_bfs_parallel_lock_and_branch_join(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 反例 3：防未探查直交、防自报低深度越 6 跳、并发加锁防超额与真实分叉/汇合 BFS。"""
    chain_emps = ("e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8")
    await _seed_employees(isolated_mysql, extra_ids=chain_emps)
    t0 = datetime.now(timezone.utc) - timedelta(hours=5)

    # 8 跳链 e1→e2→e3→e4→e5→e6→e7→e8 + 分叉汇合 alice→bob→(carol,e1)→e2
    r_ids: list[str] = []
    for idx in range(len(chain_emps) - 1):
        r_ids.append(
            await _insert_relay_with_time(
                isolated_mysql,
                from_employee_id=chain_emps[idx],
                to_employee_id=chain_emps[idx + 1],
                summary=f"hop-{idx + 1}",
                created_at=t0 + timedelta(minutes=idx),
            )
        )
    r_seed = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="branch-root",
        created_at=t0 + timedelta(hours=1),
    )
    r_branch_1 = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="carol",
        summary="branch-1",
        created_at=t0 + timedelta(hours=1, minutes=5),
    )
    r_branch_2 = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="e1",
        summary="branch-2",
        created_at=t0 + timedelta(hours=1, minutes=6),
    )
    r_join = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="carol",
        to_employee_id="e1",
        summary="merge-join",
        created_at=t0 + timedelta(hours=1, minutes=10),
    )

    provider = FakeChatProvider([])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        cutoff = t0 + timedelta(hours=4)
        seed_rec = await stack["relay_repo"].get_by_id_for_miner(r_seed)
        assert seed_rec is not None

        # 1) max_trace_nodes=1 时直接提交 3 个未探查 ID 必须失败
        dec1 = TraceDecision()
        tools_cap1 = build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=cutoff,
            default_since=t0 - timedelta(hours=1),
            default_lookahead_hours=72,
            allowed_frozen_relay_ids=set(r_ids + [r_seed, r_branch_1, r_branch_2, r_join]),
            max_trace_nodes=1,
            max_trace_depth=6,
            relay_repo=stack["relay_repo"],
            work_note_service=stack["note_svc"],
            event_service=stack["event_svc"],
            decision=dec1,
            seed_relays=[seed_rec],
        )
        submit_fn = next(t.executor for t in tools_cap1 if t.name == "submit_trace_result")
        res_bad = await submit_fn(
            SubmitTraceResultArguments(
                matched_relay_ids=[r_branch_1, r_branch_2, r_join],
                title="越界提交",
            )
        )
        assert res_bad.result.status == "failed"

        # 2) 并发并行 inspect_employee_window 受 bfs_lock 串行，节点绝不超额
        dec_par = TraceDecision()
        tools_par = build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=cutoff,
            default_since=t0 - timedelta(hours=1),
            default_lookahead_hours=72,
            allowed_frozen_relay_ids=set(r_ids + [r_seed, r_branch_1, r_branch_2, r_join]),
            max_trace_nodes=3,
            max_trace_depth=6,
            relay_repo=stack["relay_repo"],
            work_note_service=stack["note_svc"],
            event_service=stack["event_svc"],
            decision=dec_par,
            seed_relays=[seed_rec],
        )
        inspect_par = next(t.executor for t in tools_par if t.name == "inspect_employee_window")
        await asyncio.gather(
            inspect_par(InspectEmployeeWindowArguments(employee_id="alice", limit=20)),
            inspect_par(InspectEmployeeWindowArguments(employee_id="bob", limit=20)),
            inspect_par(InspectEmployeeWindowArguments(employee_id="bob", limit=20)),
        )
        assert len(dec_par.explored_relay_ids) <= 3

        # 3) 真实跳数超过 6 跳硬上限被拒（无 hop_depth 自报字段可用）
        e1_rec = await stack["relay_repo"].get_by_id_for_miner(r_ids[0])
        assert e1_rec is not None
        dec_depth = TraceDecision()
        tools_depth = build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=cutoff,
            default_since=t0 - timedelta(hours=1),
            default_lookahead_hours=72,
            allowed_frozen_relay_ids=set(r_ids),
            max_trace_nodes=20,
            max_trace_depth=6,
            relay_repo=stack["relay_repo"],
            work_note_service=stack["note_svc"],
            event_service=stack["event_svc"],
            decision=dec_depth,
            seed_relays=[e1_rec],
        )
        inspect_d = next(t.executor for t in tools_depth if t.name == "inspect_employee_window")
        # 逐跳推进至 e7（depth=6），再探查 e7 时 true_hop=7 必须拒绝
        for emp_name in ("e2", "e3", "e4", "e5", "e6", "e7"):
            r = await inspect_d(InspectEmployeeWindowArguments(employee_id=emp_name, limit=20))
            assert r.result.status == "succeeded", f"failed at {emp_name}: {r.result.tool_result}"
        r_over = await inspect_d(InspectEmployeeWindowArguments(employee_id="e8", limit=20))
        assert r_over.result.status == "failed"

        # 4) 真实分叉汇合（alice→bob→carol/e1→merge_join）探查后可成功提交
        dec_bj = TraceDecision()
        tools_bj = build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=cutoff,
            default_since=t0 - timedelta(hours=1),
            default_lookahead_hours=72,
            allowed_frozen_relay_ids={r_seed, r_branch_1, r_branch_2, r_join},
            max_trace_nodes=20,
            max_trace_depth=6,
            relay_repo=stack["relay_repo"],
            work_note_service=stack["note_svc"],
            event_service=stack["event_svc"],
            decision=dec_bj,
            seed_relays=[seed_rec],
        )
        inspect_bj = next(t.executor for t in tools_bj if t.name == "inspect_employee_window")
        submit_bj = next(t.executor for t in tools_bj if t.name == "submit_trace_result")
        assert (await inspect_bj(InspectEmployeeWindowArguments(employee_id="bob", limit=20))).result.status == "succeeded"
        assert (await inspect_bj(InspectEmployeeWindowArguments(employee_id="carol", limit=20))).result.status == "succeeded"
        ok_sub = await submit_bj(
            SubmitTraceResultArguments(
                matched_relay_ids=[r_seed, r_branch_1, r_branch_2, r_join],
                title="分叉汇合链",
                summary="验证真实 BFS 探查后提交成功。",
            )
        )
        assert ok_sub.result.status == "succeeded"
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_finding4_sensitive_substring_cross_chunk_and_base64_history_redaction(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 反例 4：250 字单行复制 23 字子串与跨分段拼接全出口拦截，Temporal history base64 解码零原文。"""
    await _seed_employees(isolated_mysql)
    secret_sub = "SECRET-DELTA-TOKEN-8842"  # 23 字符
    long_line = ("正常前缀说明文字" * 15) + secret_sub + ("正常后缀说明文字" * 15)
    assert len(long_line) >= 250

    provider = FakeChatProvider([])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        uploaded = await stack["art_svc"].upload_artifact(
            "alice",
            filename="long-sensitive.txt",
            content_bytes=long_line.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        aid = uploaded.artifact.artifact_id
        cut = long_line.index(secret_sub) + 10  # 故意从敏感子串正中切分两块

        sub = Stage2Submission()
        pool = FrozenAvatarPool(wisp_manager=stack["manager"], employee_repo=stack["emp_repo"])
        s2_tools = build_stage2_investigator_tools(
            run_id="f4-run",
            event_id=new_uuid_v4(),
            dry_run=True,
            avatar_pool=pool,
            artifact_service=stack["art_svc"],
            guidance_service=stack["guidance_svc"],
            guidance_max_active=5,
            submission=sub,
        )
        read_fn = next(t.executor for t in s2_tools if t.name == "read_employee_artifact_chunk")
        leave_fn = next(t.executor for t in s2_tools if t.name == "leave_scoped_guidance_note")
        submit_s2_fn = next(t.executor for t in s2_tools if t.name == "submit_stage2_findings")

        from app.agent.relay_miner.tool.stage2_tools import (
            LeaveScopedGuidanceArguments,
            ReadArtifactChunkArguments,
            SubmitClosureVerdictArguments,
            SubmitStage2FindingsArguments,
        )

        # 真正分段读取，将 23 字子串切在两段边界
        r1 = await read_fn(ReadArtifactChunkArguments(employee_id="alice", artifact_id=aid, offset=0, max_chars=max(100, cut)))
        r2 = await read_fn(ReadArtifactChunkArguments(employee_id="alice", artifact_id=aid, offset=max(100, cut), max_chars=500))
        assert r1.result.status == "succeeded" and r2.result.status == "succeeded"

        # 拦截 1：stage2_findings evidence_refs.note 复制 23 字敏感子串
        bad_s2 = await submit_s2_fn(
            SubmitStage2FindingsArguments(
                summary="脱敏摘要",
                evidence_refs=[{"artifact_id": aid, "note": f"引用 {secret_sub}"}],
            )
        )
        assert bad_s2.result.status == "failed"

        # 拦截 2：leave_scoped_guidance_note 复制敏感子串
        bad_g = await leave_fn(
            LeaveScopedGuidanceArguments(
                employee_id="alice",
                slot_tag="g1",
                topic="核对提醒",
                guidance_text=f"请核实 {secret_sub}",
            )
        )
        assert bad_g.result.status == "failed"

        # 拦截 3：closure_verdict.reason 复制跨分段敏感片段（同时共享同一 sealed_guard 语义）
        verdict = ClosureVerdict(sealed_guard=sub.sealed_guard)
        c_tools = build_closure_verifier_tools(
            run_id="f4-run",
            event_id=new_uuid_v4(),
            dry_run=True,
            avatar_pool=pool,
            artifact_service=stack["art_svc"],
            guidance_service=stack["guidance_svc"],
            guidance_max_active=5,
            verdict=verdict,
        )
        submit_c_fn = next(t.executor for t in c_tools if t.name == "submit_closure_verdict")
        bad_c = await submit_c_fn(
            SubmitClosureVerdictArguments(
                decision="still_open",
                root_confirmed=False,
                leaf_all_clear=False,
                reason=f"发现 {secret_sub}",
            )
        )
        assert bad_c.result.status == "failed"

        # 拦截 4：Activity 异常脱敏，绝不透传原始异常敏感内容
        async def _boom() -> None:
            raise RuntimeError(f"db failed with {secret_sub}")

        with pytest.raises(ApplicationError) as exc_info:
            await _run_redacted_activity(_boom())
        assert secret_sub not in str(exc_info.value)
        assert exc_info.value.type == "RuntimeError"
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_finding5_checkpoint3_1b_retry_max_events_cap_and_long_idempotency_keys(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 反例 5：1B 续接 open 后崩溃重试保持 open 不重跑；max_events=1 重试/dry_run 守限；超长幂等键不截断 slot。"""
    await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=5)

    # 1) 超长 run_id + employee_id 幂等键保留完整 slot_tag 与 seed_relay_id，零碰撞
    long_run = "r" * 80
    long_emp = "e" * 60
    eid = new_uuid_v4()
    k1 = build_guidance_idempotency_key(long_run, eid, long_emp, "slot_alpha")
    k2 = build_guidance_idempotency_key(long_run, eid, long_emp, "slot_beta")
    assert len(k1) <= 128 and len(k2) <= 128
    assert k1 != k2 and k1.endswith(":slot_alpha") and k2.endswith(":slot_beta")
    seed_id = new_uuid_v4()
    ek = build_event_idempotency_key(long_run, seed_id)
    assert len(ek) <= 128 and ek.endswith(f":{seed_id}")

    # 2) 准备 1 条 awaiting_closure 旧链 + 1 条续接交互 r_ext + 2 条新链交互 r_new_a / r_new_b
    r_old = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="旧待核实链",
        created_at=base_time,
    )
    r_ext = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="alice",
        summary="续接进展",
        created_at=base_time + timedelta(minutes=30),
    )
    r_new_a = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="carol",
        to_employee_id="alice",
        summary="新链甲",
        created_at=base_time + timedelta(hours=1),
    )
    r_new_b = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="carol",
        to_employee_id="bob",
        summary="新链乙",
        created_at=base_time + timedelta(hours=2),
    )

    tracer_calls = {"extend": 0}

    def _all_user_text(messages: list[dict[str, Any]]) -> str:
        parts: list[str] = []
        for msg in messages:
            if msg.get("role") == "user":
                content = msg.get("content")
                if isinstance(content, str):
                    parts.append(content)
                elif isinstance(content, list):
                    parts.extend(str(p.get("text") or "") for p in content if isinstance(p, dict))
        return "\n".join(parts)

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        user_text = _all_user_text(messages)
        if "submit_closure_verdict" in tool_names:
            if not _has_tool_result(messages, "submit_closure_verdict"):
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "awaiting_closure", "root_confirmed": False, "leaf_all_clear": False, "reason": "待核实"},
                )
            return make_finish_completion("done")
        if "submit_trace_result" in tool_names:
            if "向下延伸" in user_text:
                tracer_calls["extend"] += 1
                if not _has_tool_result(messages, "inspect_employee_window"):
                    return make_tool_call_completion("inspect_employee_window", {"employee_id": "bob", "limit": 20})
                if not _has_tool_result(messages, "submit_trace_result"):
                    fb_payload = _last_tool_payload(messages)
                    matched = [r_ext] if any(r_ext in ln and "已归属" not in ln for ln in fb_payload.splitlines()) else []
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {"matched_relay_ids": matched, "summary": "续接进展并回切 open" if matched else "无新增续接"},
                    )
                return make_finish_completion("done")
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {"matched_relay_ids": [], "title": "新链", "summary": "独立新链"},
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(40)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        old_evt = await stack["event_svc"].create_event(
            title="待核实旧链",
            summary="初始",
            items=[EventItemInput(relay_id=r_old, role_in_event="root_seed", hop_order=0)],
            status="awaiting_closure",
            stage2_status="skipped",
        )
        counts = {"freeze": 0, "sweep": 0, "mine": 0}
        injected = {"sweep_crashed": False, "mine_crashed": False}
        cutoff_iso = (base_time + timedelta(hours=3)).isoformat()

        @activity.defn(name=FREEZE_SNAPSHOT_ACTIVITY)
        async def _act_freeze(req: FreezeSnapshotInput) -> FreezeSnapshotOutput:
            counts["freeze"] += 1
            return await stack["miner"].freeze_snapshot(req)

        @activity.defn(name=VERIFY_STAGING_EVENT_ACTIVITY)
        async def _act_verify(req: VerifyStagingEventInput) -> VerifyStagingEventOutput:
            return await stack["miner"].verify_staging_event(req, on_heartbeat=activity.heartbeat)

        @activity.defn(name=SWEEP_OR_EXTEND_EVENT_ACTIVITY)
        async def _act_sweep(req: SweepOrExtendEventInput) -> SweepOrExtendEventOutput:
            counts["sweep"] += 1
            out = await stack["miner"].sweep_or_extend_event(req, on_heartbeat=activity.heartbeat)
            if not injected["sweep_crashed"]:
                injected["sweep_crashed"] = True
                # 1B 已续接并将 awaiting_closure 回切 open，回报前崩溃
                raise RuntimeError("crash after 1b extend commit")
            return out

        @activity.defn(name=MINE_NEXT_NEW_EVENT_ACTIVITY)
        async def _act_mine(req: MineNextNewEventInput) -> MineNextNewEventOutput:
            counts["mine"] += 1
            out = await stack["miner"].mine_next_new_event(req, on_heartbeat=activity.heartbeat)
            if not injected["mine_crashed"]:
                injected["mine_crashed"] = True
                raise RuntimeError("crash after create_event commit")
            return out

        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="wisp-t021-f5-queue",
                workflows=[RelayMiningWorkflow],
                activities=[_act_freeze, _act_verify, _act_sweep, _act_mine],
            ):
                handle = await env.client.start_workflow(
                    RelayMiningWorkflow.run,
                    RelayMiningWorkflowInput(
                        run_id="f5-run",
                        options=RelayMinerRunOptions(cutoff_at_iso=cutoff_iso, max_events_per_run=1),
                    ),
                    id="wisp-t021-f5-wf",
                    task_queue="wisp-t021-f5-queue",
                )
                result = await handle.result()
                history = await handle.fetch_history()

        assert counts["freeze"] == 1
        assert counts["sweep"] == 2
        assert counts["mine"] == 2  # 1 次提交后崩 + 1 次 deduplicated_existing 计入上限，绝不再挖 r_new_b！
        assert result.reopened_event_ids == [old_evt.event.event_id]
        assert result.remaining_frozen_count == 1  # r_new_b 仍保留在冻结集中未被提前消化
        # 1B 崩溃重试后未重跑 extend tracer（仅第一次调用 3 轮）
        assert tracer_calls["extend"] == 3
        reloaded = await stack["event_svc"].get_event(old_evt.event.event_id)
        assert reloaded is not None and reloaded.status == "open"

        # 验证离线 Replayer 通过
        replay_res = await Replayer(workflows=[RelayMiningWorkflow]).replay_workflow(history, raise_on_replay_failure=True)
        assert replay_res.replay_failure is None

        # dry_run 下 max_events_per_run=1 也必须严格停在 1 次预览
        dry_calls = {"mine": 0}
        orig_mine = stack["miner"].mine_next_new_event

        async def _count_dry(req, **kw):
            dry_calls["mine"] += 1
            return await orig_mine(req, **kw)

        stack["miner"].mine_next_new_event = _count_dry  # type: ignore[method-assign]
        await stack["miner"].run_local(
            run_id="f5-dry-cap",
            options=RelayMinerRunOptions(
                cutoff_at_iso=cutoff_iso,
                max_events_per_run=1,
                dry_run=True,
            ),
        )
        assert dry_calls["mine"] == 1
        stack["miner"].mine_next_new_event = orig_mine  # type: ignore[method-assign]
        # 确认未创建第 2 条新事件（DB 中仅有 old_evt + r_new_a）
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM wisp_events")
                assert int((await cur.fetchone())[0]) == 2
        assert await stack["event_svc"].get_claimed_event_for_relay(r_new_b) is None
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_finding6_global_agent_runtime_order_and_periodic_heartbeat(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 反例 6：真实执行 AgentRuntime 全局调度 Agent（强制顺序、禁伪造）并实测模型等待期保活心跳。"""
    await _seed_employees(isolated_mysql)
    t0 = datetime.now(timezone.utc) - timedelta(hours=3)
    r_old = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="全局旧链",
        created_at=t0,
    )
    r_new = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="carol",
        summary="全局新链",
        created_at=t0 + timedelta(minutes=30),
    )

    state_flags = {
        "early_mine_rejected": False,
        "early_sweep_rejected": False,
        "global_step": 0,
        "discovered_eid": "",
        "premature_mode": False,
    }
    uuid_re = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

    class SlowFakeChatProvider(FakeChatProvider):
        async def create_chat_completion(self, **kwargs):
            await asyncio.sleep(0.06)
            return await super().create_chat_completion(**kwargs)

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "freeze_relay_snapshot" in tool_names:
            step = state_flags["global_step"]
            state_flags["global_step"] += 1
            if state_flags["premature_mode"]:
                if step == 0:
                    return make_tool_call_completion("freeze_relay_snapshot", {})
                # 故意忽略返回的 staging_event_ids 提前收口 → 必须抛 RuntimeError
                return make_finish_completion("提前结束。")
            if step == 0:
                return make_tool_call_completion("freeze_relay_snapshot", {})
            if step == 1:
                # 严禁从闭包偷带 ID：严格从 freeze_relay_snapshot 工具反馈正文解析 staging_event_ids！
                fb = _last_tool_payload(messages)
                found = uuid_re.findall(fb)
                assert found, f"freeze_relay_snapshot 工具反馈未包含 staging_event_ids: {fb}"
                state_flags["discovered_eid"] = found[0]
                return make_tool_call_completion("mine_next_frozen_event", {})
            if step == 2:
                if "必须先完成全部 Step 1" in _last_tool_payload(messages):
                    state_flags["early_mine_rejected"] = True
                return make_tool_call_completion("sweep_or_extend_staging_event", {"event_id": state_flags["discovered_eid"]})
            if step == 3:
                if "请先调用 verify_staging_event" in _last_tool_payload(messages):
                    state_flags["early_sweep_rejected"] = True
                return make_tool_call_completion("verify_staging_event", {"event_id": state_flags["discovered_eid"]})
            if step == 4:
                return make_tool_call_completion("sweep_or_extend_staging_event", {"event_id": state_flags["discovered_eid"]})
            if step == 5:
                return make_tool_call_completion("mine_next_frozen_event", {})
            return make_finish_completion("全局调度 Agent 完成。")
        if "submit_closure_verdict" in tool_names:
            if not _has_tool_result(messages, "submit_closure_verdict"):
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "awaiting_closure", "root_confirmed": False, "leaf_all_clear": False, "reason": "待核实"},
                )
            return make_finish_completion("ok")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {"matched_relay_ids": [], "title": "全局新链", "summary": "新链核查完毕"},
                )
            return make_finish_completion("ok")
        return make_finish_completion("ok")

    provider = SlowFakeChatProvider([_script for _ in range(50)])
    stack = _build_stack(isolated_mysql, tmp_path, provider, heartbeat_interval_seconds=0.02)
    heartbeats: list[str] = []
    try:
        old_evt = await stack["event_svc"].create_event(
            title="全局旧链",
            summary="初始",
            items=[EventItemInput(relay_id=r_old, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )
        # 1) 验证提前 finish_task 绝不假成功
        state_flags["premature_mode"] = True
        with pytest.raises(RuntimeError, match="提前收口"):
            await stack["miner"].run_with_global_agent(
                run_id="f6-premature-run",
                options=RelayMinerRunOptions(cutoff_at_iso=(t0 + timedelta(hours=2)).isoformat()),
            )

        # 2) 验证只从工具反馈解析 event_id 的完整全局调度闭环 + 周期性保活心跳
        state_flags["premature_mode"] = False
        state_flags["global_step"] = 0
        res = await stack["miner"].run_with_global_agent(
            run_id="f6-global-run",
            options=RelayMinerRunOptions(cutoff_at_iso=(t0 + timedelta(hours=2)).isoformat()),
            on_heartbeat=heartbeats.append,
        )
        assert state_flags["discovered_eid"] == old_evt.event.event_id
        assert state_flags["early_mine_rejected"] is True
        assert state_flags["early_sweep_rejected"] is True
        assert res.staging_checked_count == 1
        assert len(res.created_event_ids) == 1
        assert await stack["event_svc"].get_claimed_event_for_relay(r_new) is not None
        assert any(":wait:" in hb for hb in heartbeats), f"missing keepalive heartbeats: {heartbeats}"
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_temporal_workflow_e2e_with_real_consult_and_base64_history_check(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """全量端到端 Temporal 故障注入（含真实根/叶问询、真实读敏感原件、history base64 全解码零明文与离线 Replayer）。"""
    await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=4)
    secret_phrase = "SENSITIVE-WORKFLOW-GUARD-7712"

    r_old = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="旧版部署核对",
        created_at=base_time,
    )
    r_new = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="carol",
        summary="新批次预算审批",
        created_at=base_time + timedelta(hours=1),
    )

    art_holder: dict[str, str] = {}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "consult_employee_avatar" not in tool_names and "read_owner_work_notes" in tool_names:
            return make_finish_completion("确认已全部闭环，无阻塞。")
        if "submit_closure_verdict" in tool_names:
            counts = _called_tool_counts(messages)
            if counts.get("consult_employee_avatar", 0) == 0:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "根确认？"})
            if counts.get("consult_employee_avatar", 0) == 1:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "叶确认？"})
            if counts.get("submit_closure_verdict", 0) == 0:
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {
                        "decision": "confirmed_done",
                        "root_confirmed": True,
                        "leaf_all_clear": True,
                        "reason": f"敏感测试文本不应入历史 {secret_phrase}",
                    },
                )
            return make_finish_completion("完成。")
        if "submit_stage2_findings" in tool_names:
            if not _has_tool_result(messages, "read_employee_artifact_chunk"):
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "carol", "artifact_id": art_holder["id"], "offset": 0, "max_chars": 200},
                )
            if not _has_tool_result(messages, "leave_scoped_guidance_note"):
                return make_tool_call_completion(
                    "leave_scoped_guidance_note",
                    {
                        "employee_id": "carol",
                        "slot_tag": "budget_check",
                        "topic": "预算补充确认",
                        "guidance_text": "有空时顺口确认一下审批节点。",
                    },
                )
            if not _has_tool_result(messages, "submit_stage2_findings"):
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {
                        "summary": "预算审批已进入复核。",
                        "stage2_status": "completed",
                        "evidence_refs": [{"artifact_id": art_holder["id"], "note": "预算材料指针"}],
                        "open_questions": ["最终放行时间？"],
                    },
                )
            return make_finish_completion("Stage 2 完成。")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                user_text = _last_user_text(messages)
                if r_new in user_text:
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {
                            "matched_relay_ids": [r_new],
                            "title": "新批次预算审批",
                            "summary": "发起预算审批。",
                            "needs_stage2": True,
                        },
                    )
                return make_tool_call_completion("submit_trace_result", {"matched_relay_ids": []})
            return make_finish_completion("追溯完成。")
        return make_finish_completion("已确认。")

    provider = FakeChatProvider([_script for _ in range(50)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        old_evt = await stack["event_svc"].create_event(
            title="旧版部署核对",
            summary="初始部署问询",
            items=[EventItemInput(relay_id=r_old, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )
        uploaded = await stack["art_svc"].upload_artifact(
            "carol",
            filename="budget-secret.txt",
            content_bytes=f"预算补充文件 {secret_phrase} 末尾说明".encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_holder["id"] = uploaded.artifact.artifact_id

        counts = {"freeze": 0, "verify": 0, "sweep": 0, "mine": 0}
        injected = {"verify_failed": False, "mine_crashed": False}
        cutoff_iso = (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()

        @activity.defn(name=FREEZE_SNAPSHOT_ACTIVITY)
        async def _act_freeze(req: FreezeSnapshotInput) -> FreezeSnapshotOutput:
            counts["freeze"] += 1
            return await _run_redacted_activity(stack["miner"].freeze_snapshot(req))

        @activity.defn(name=VERIFY_STAGING_EVENT_ACTIVITY)
        async def _act_verify(req: VerifyStagingEventInput) -> VerifyStagingEventOutput:
            counts["verify"] += 1
            if not injected["verify_failed"]:
                injected["verify_failed"] = True
                return await _run_redacted_activity(_raise_sensitive_boom(secret_phrase))
            return await _run_redacted_activity(
                stack["miner"].verify_staging_event(req, on_heartbeat=activity.heartbeat)
            )

        @activity.defn(name=SWEEP_OR_EXTEND_EVENT_ACTIVITY)
        async def _act_sweep(req: SweepOrExtendEventInput) -> SweepOrExtendEventOutput:
            counts["sweep"] += 1
            return await _run_redacted_activity(
                stack["miner"].sweep_or_extend_event(req, on_heartbeat=activity.heartbeat)
            )

        @activity.defn(name=MINE_NEXT_NEW_EVENT_ACTIVITY)
        async def _act_mine(req: MineNextNewEventInput) -> MineNextNewEventOutput:
            counts["mine"] += 1
            out = await stack["miner"].mine_next_new_event(req, on_heartbeat=activity.heartbeat)
            if not injected["mine_crashed"]:
                injected["mine_crashed"] = True
                return await _run_redacted_activity(_raise_sensitive_boom(secret_phrase))
            return out

        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="wisp-t021-e2e-fault-queue",
                workflows=[RelayMiningWorkflow],
                activities=[_act_freeze, _act_verify, _act_sweep, _act_mine],
            ):
                handle = await env.client.start_workflow(
                    RelayMiningWorkflow.run,
                    RelayMiningWorkflowInput(
                        run_id="t021-fault-run",
                        options=RelayMinerRunOptions(cutoff_at_iso=cutoff_iso, stage2_enabled=True),
                    ),
                    id="wisp-t021-fault-wf",
                    task_queue="wisp-t021-e2e-fault-queue",
                )
                result = await handle.result()
                history = await handle.fetch_history()

        replayer = Replayer(workflows=[RelayMiningWorkflow])
        replay_res = await replayer.replay_workflow(history, raise_on_replay_failure=True)
        assert replay_res.replay_failure is None
        assert counts == {"freeze": 1, "verify": 2, "sweep": 1, "mine": 2}
        assert result.archived_done_event_ids == [old_evt.event.event_id]
        assert len(result.deduplicated_event_ids) == 1
        assert result.remaining_frozen_count == 0

        # 逐条 base64 解码 Temporal history 全部 payload 与 failure 确认零敏感明文！
        decoded_all = _decode_temporal_history_all_strings(history)
        assert secret_phrase not in decoded_all

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM wisp_events")
                assert int((await cur.fetchone())[0]) == 2
                await cur.execute("SELECT COUNT(*) FROM wisp_guidance_notes")
                assert int((await cur.fetchone())[0]) == 1
    finally:
        await stack["manager"].close()


async def _raise_sensitive_boom(secret: str) -> Any:
    raise RuntimeError(f"boom containing {secret}")


@pytest.mark.asyncio
async def test_rework2_miner_avatar_isolation_dryrun_cutoff_and_sensitive_guard(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #2 反例 2：(a) dry-run 矿工分身禁自主写小纸条；(b) 分身查询被 cutoff_at 钳制；(c) 分身禁读敏感正文且不削弱 T-019。"""
    emps = await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=4)
    cutoff_time = base_time + timedelta(hours=1)
    secret_phrase = "MINER-AVATAR-SENSITIVE-4429"
    late_marker = "LATE-RELAY-AFTER-CUTOFF-8810"

    r_old = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="旧待核实事件",
        created_at=base_time,
    )
    # 晚于 cutoff_time 的交互与工作笔记
    await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="carol",
        summary=late_marker,
        created_at=cutoff_time + timedelta(minutes=30),
    )

    seen = {
        "miner_avatar_has_leave_tool": None,
        "non_miner_avatar_has_leave_tool": None,
        "relays_feedback": "",
        "notes_feedback": "",
        "artifact_reject_feedback": "",
    }
    art_holder: dict[str, str] = {}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        # 矿工分身（无 consult_employee_avatar，无 leave_guidance_note）
        if "consult_employee_avatar" not in tool_names and "read_owner_work_notes" in tool_names:
            seen["miner_avatar_has_leave_tool"] = "leave_guidance_note" in tool_names
            counts = _called_tool_counts(messages)
            if counts.get("read_owner_relays", 0) == 0:
                return make_tool_call_completion(
                    "read_owner_relays",
                    {"direction": "all", "until_iso": (cutoff_time + timedelta(hours=5)).isoformat()},
                )
            if counts.get("read_owner_work_notes", 0) == 0:
                seen["relays_feedback"] = _last_tool_payload(messages)
                return make_tool_call_completion(
                    "read_owner_work_notes",
                    {"until_iso": (cutoff_time + timedelta(hours=5)).isoformat()},
                )
            if counts.get("inspect_owner_artifact", 0) == 0:
                seen["notes_feedback"] = _last_tool_payload(messages)
                return make_tool_call_completion(
                    "inspect_owner_artifact",
                    {"artifact_id": art_holder["id"], "offset": 0, "max_chars": 200},
                )
            seen["artifact_reject_feedback"] = _last_tool_payload(messages)
            return make_finish_completion("分身答复完成（未读取敏感正文）。")

        if "submit_closure_verdict" in tool_names:
            if not _has_tool_result(messages, "consult_employee_avatar"):
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "请核查状态"})
            if not _has_tool_result(messages, "submit_closure_verdict"):
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "awaiting_closure", "root_confirmed": False, "leaf_all_clear": False, "reason": "待核实"},
                )
            return make_finish_completion("ok")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        uploaded = await stack["art_svc"].upload_artifact(
            "alice",
            filename="sens.txt",
            content_bytes=f"绝密样文 {secret_phrase}".encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_holder["id"] = uploaded.artifact.artifact_id
        # 调整原件 created_at <= cutoff_time，验证是因敏感级被拒而非时间过滤
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_artifacts SET created_at = %s WHERE artifact_id = %s",
                (to_mysql_utc_naive(base_time), art_holder["id"]),
            )
            late_nid = new_uuid_v4()
            await cur.execute(
                "INSERT INTO wisp_work_notes (note_id, employee_id, idempotency_key, category, relative_path, title, description, sha256, size_bytes, line_count, tags_json, visibility, version, created_at, updated_at) "
                "VALUES (%s, 'alice', %s, 'task', %s, %s, %s, %s, %s, 1, '[]', 'private', 1, %s, %s)",
                (
                    late_nid,
                    f"late-note-{new_uuid_v4()}",
                    f"late/{late_nid[:8]}.md",
                    late_marker[:200],
                    late_marker[:500],
                    "0" * 64,
                    len(late_marker.encode("utf-8")),
                    to_mysql_utc_naive(cutoff_time + timedelta(minutes=20)),
                    to_mysql_utc_naive(cutoff_time + timedelta(minutes=20)),
                ),
            )

        await stack["event_svc"].create_event(
            title="旧待核实事件",
            summary="初始",
            items=[EventItemInput(relay_id=r_old, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )

        # 执行 dry_run=True, stage1_only=True
        await stack["miner"].run_local(
            run_id="rw2-dry-check",
            options=RelayMinerRunOptions(
                cutoff_at_iso=cutoff_time.isoformat(),
                dry_run=True,
                stage1_only=True,
            ),
        )
        # (a) 矿工分身绝无自主写小纸条工具，且 DB 严格 0 行
        assert seen["miner_avatar_has_leave_tool"] is False
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*), COUNT(idempotency_key) FROM wisp_guidance_notes")
                assert (await cur.fetchone()) == (0, 0)
        # (b) 晚于 cutoff_at 的交互与笔记均不可见（即使模型传入更晚 until_iso）
        assert late_marker not in seen["relays_feedback"]
        assert late_marker not in seen["notes_feedback"]
        # (c) 敏感原件正文被矿工分身拒绝读取
        assert secret_phrase not in seen["artifact_reject_feedback"]
        assert "禁止读取隐藏或敏感" in seen["artifact_reject_feedback"]

        # 验证 T-019 非矿工默认 open_frozen_avatar 仍完整保留 6 工具（含 leave_guidance_note）
        async with stack["manager"].open_frozen_avatar(emps["alice"]) as t019_avatar:
            t019_tools = {t.name for t in t019_avatar._fork_agent._session.tools}  # type: ignore[union-attr]
            assert "leave_guidance_note" in t019_tools
            assert "inspect_owner_artifact" in t019_tools
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_step0_freeze_step1_before_step2_sweep_1a_and_extend_1b(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """恢复 §4 正向全验收：Step 0 冻结隔离、Step 1 先于 Step 2、1A 收尾防孤儿、1B 自动重开重算叶、硬链折叠、跨词轻瞟与仅 done 准入。"""
    await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=10)
    cutoff_time = base_time + timedelta(hours=5)

    r_old_1a = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="发布包审批进度确认",
        created_at=base_time,
    )
    r_old_1b = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="供应商合同付款确认",
        created_at=base_time + timedelta(minutes=10),
    )
    r_ending = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="alice",
        intent="notify",
        status="closed",
        summary="发布包已顺利上线归档",
        created_at=base_time + timedelta(hours=1),
    )
    r_ext = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="carol",
        summary="合同付款转财务 Carol 盖章",
        created_at=base_time + timedelta(hours=1, minutes=30),
    )
    corr_new = new_uuid_v4()
    r_new_1 = await _insert_relay_with_time(
        isolated_mysql,
        correlation_id=corr_new,
        from_employee_id="alice",
        to_employee_id="bob",
        hop_count=1,
        summary="客户压测资源申请",
        created_at=base_time + timedelta(hours=2),
    )
    r_new_2 = await _insert_relay_with_time(
        isolated_mysql,
        correlation_id=corr_new,
        parent_relay_id=r_new_1,
        from_employee_id="bob",
        to_employee_id="alice",
        hop_count=2,
        summary="压测环境配额待确认",
        created_at=base_time + timedelta(hours=2, minutes=10),
    )
    r_new_3 = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="carol",
        summary="临时云主机预算核批",
        created_at=base_time + timedelta(hours=2, minutes=30),
    )

    call_log: list[str] = []
    event_ids: dict[str, str] = {}

    def _all_user_text(messages: list[dict[str, Any]]) -> str:
        parts: list[str] = []
        for msg in messages:
            if msg.get("role") == "user":
                content = msg.get("content")
                if isinstance(content, str):
                    parts.append(content)
                elif isinstance(content, list):
                    parts.extend(str(p.get("text") or "") for p in content if isinstance(p, dict))
        return "\n".join(parts)

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        user_text = _all_user_text(messages)
        if "consult_employee_avatar" not in tool_names and "read_owner_work_notes" in tool_names:
            return make_finish_completion("已确认真实闭环或当前未知状态。")
        if "submit_closure_verdict" in tool_names:
            counts = _called_tool_counts(messages)
            if event_ids["1a"] in user_text:
                call_log.append("verify:1a")
                if counts.get("consult_employee_avatar", 0) == 0:
                    return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "根确认？"})
                if counts.get("consult_employee_avatar", 0) == 1:
                    return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "叶确认？"})
                if counts.get("submit_closure_verdict", 0) == 0:
                    return make_tool_call_completion(
                        "submit_closure_verdict",
                        {"decision": "confirmed_done", "root_confirmed": True, "leaf_all_clear": True, "reason": "双确认"},
                    )
                return make_finish_completion("done")
            call_log.append("verify:1b")
            if counts.get("submit_closure_verdict", 0) == 0:
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "awaiting_closure", "root_confirmed": False, "leaf_all_clear": False, "reason": "未知"},
                )
            return make_finish_completion("done")
        if "submit_trace_result" in tool_names:
            if event_ids["1a"] in user_text:
                call_log.append("sweep:1a")
                if not _has_tool_result(messages, "inspect_employee_window"):
                    return make_tool_call_completion("inspect_employee_window", {"employee_id": "bob", "limit": 20})
                if not _has_tool_result(messages, "submit_trace_result"):
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {"matched_relay_ids": [r_ending], "title": "发布包审批", "summary": "收尾大结局通知。"},
                    )
                return make_finish_completion("done")
            if event_ids["1b"] in user_text:
                call_log.append("extend:1b")
                if not _has_tool_result(messages, "inspect_employee_window"):
                    return make_tool_call_completion("inspect_employee_window", {"employee_id": "bob", "limit": 20})
                if not _has_tool_result(messages, "submit_trace_result"):
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {"matched_relay_ids": [r_ext], "title": "供应商合同付款", "summary": "延长至财务 Carol。"},
                    )
                return make_finish_completion("done")
            call_log.append("trace:new")
            if not _has_tool_result(messages, "inspect_employee_window"):
                return make_tool_call_completion("inspect_employee_window", {"employee_id": "bob", "limit": 20})
            if not _has_tool_result(messages, "peek_employee_work_notes"):
                return make_tool_call_completion("peek_employee_work_notes", {"employee_id": "bob", "query": "预算"})
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_new_1, r_new_2, r_new_3],
                        "title": "客户压测与云主机预算协同",
                        "summary": "硬链折叠与跨词连接成链。",
                        "needs_stage2": False,
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(60)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        await stack["note_svc"].append_note(
            "bob",
            content="客户压测环境配额实际对应临时云主机预算核批事项。",
            category="task",
            visibility="private",
        )
        evt_1a = await stack["event_svc"].create_event(
            title="发布包审批事件",
            summary="初始",
            items=[EventItemInput(relay_id=r_old_1a, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )
        evt_1b = await stack["event_svc"].create_event(
            title="供应商合同付款",
            summary="初始",
            items=[EventItemInput(relay_id=r_old_1b, role_in_event="root_seed", hop_order=0)],
            status="awaiting_closure",
            stage2_status="skipped",
        )
        event_ids["1a"] = evt_1a.event.event_id
        event_ids["1b"] = evt_1b.event.event_id

        future_rid = await _insert_relay_with_time(
            isolated_mysql,
            from_employee_id="alice",
            to_employee_id="carol",
            summary="运行期新增未来交互",
            created_at=cutoff_time + timedelta(minutes=15),
        )

        result = await stack["miner"].run_local(
            run_id="rw2-order-run",
            options=RelayMinerRunOptions(cutoff_at_iso=cutoff_time.isoformat()),
        )
        assert result.initial_frozen_count == 5
        assert result.remaining_frozen_count == 0
        assert result.archived_done_event_ids == [event_ids["1a"]]
        assert result.extended_event_ids == [event_ids["1b"]]
        assert result.reopened_event_ids == [event_ids["1b"]]
        assert len(result.created_event_ids) == 1

        first_new_idx = call_log.index("trace:new")
        assert all(i < first_new_idx for i, tag in enumerate(call_log) if tag.startswith(("verify:", "sweep:", "extend:")))

        items_1a = {it.relay_id for it in await stack["event_svc"].list_event_items(event_ids["1a"])}
        assert {r_old_1a, r_ending}.issubset(items_1a)
        loaded_1a = await stack["event_svc"].get_event(event_ids["1a"])
        assert loaded_1a is not None and loaded_1a.status == "done" and loaded_1a.closed_at is not None
        with pytest.raises(ConflictError):
            await stack["event_repo"].record_closure_check(
                event_ids["1a"],
                expected_version=loaded_1a.version,
                next_status="open",
                closure_check={"reason": "immutable"},
            )

        # 1B 延长后回切 open 且叶员工由 bob 重算为 carol！
        loaded_1b = await stack["event_svc"].get_event(event_ids["1b"])
        assert loaded_1b is not None and loaded_1b.status == "open"
        assert "carol" in loaded_1b.leaf_employee_ids

        # 新链包含硬折叠与跨 corr BFS 节点，且隔离 future_rid
        new_items = {it.relay_id for it in await stack["event_svc"].list_event_items(result.created_event_ids[0])}
        assert new_items == {r_new_1, r_new_2, r_new_3}
        assert future_rid not in new_items

        # 仅 done 准入 Stage 3 水位队列
        assert [e.event_id for e in await stack["event_svc"].list_events_pending_ontology_sync()] == [event_ids["1a"]]
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_leaf_only_confirm_stays_open_merge_and_stage1_only(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """恢复 §4：仅叶确认保持 open 拒入 Stage 3、旧链合并与 stage1_only 跳过 Step 2。"""
    await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=6)
    r_seed = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="需求评审排期确认",
        created_at=base_time,
    )
    r_merge = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="bob",
        to_employee_id="carol",
        summary="需求评审会议室预约",
        created_at=base_time + timedelta(minutes=30),
    )
    holder: dict[str, str] = {}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "consult_employee_avatar" not in tool_names and "read_owner_work_notes" in tool_names:
            return make_finish_completion("叶子清楚，根节点还没表态。")
        if "submit_closure_verdict" in tool_names:
            counts = _called_tool_counts(messages)
            if counts.get("consult_employee_avatar", 0) == 0:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "根确认？"})
            if counts.get("consult_employee_avatar", 0) == 1:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "叶确认？"})
            if counts.get("submit_closure_verdict", 0) == 0:
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {"decision": "confirmed_done", "root_confirmed": False, "leaf_all_clear": True, "reason": "仅叶确认"},
                )
            return make_finish_completion("done")
        if "submit_trace_result" in tool_names:
            user_text = _last_user_text(messages)
            if r_merge in user_text:
                if not _has_tool_result(messages, "inspect_employee_window"):
                    return make_tool_call_completion("inspect_employee_window", {"employee_id": "bob", "limit": 20})
                if not _has_tool_result(messages, "submit_trace_result"):
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {"matched_relay_ids": [r_merge], "merge_target_event_id": holder["id"], "summary": "并入已有评审事件"},
                    )
            elif not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion("submit_trace_result", {"matched_relay_ids": []})
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(40)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        evt = await stack["event_svc"].create_event(
            title="需求评审排期",
            summary="初始",
            items=[EventItemInput(relay_id=r_seed, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )
        holder["id"] = evt.event.event_id
        cut_iso = (base_time + timedelta(hours=2)).isoformat()

        # stage1_only=True 仅跑 Step 1，跳过 Step 2（r_merge 留在冻结集）
        s1_res = await stack["miner"].run_local(
            run_id="rw2-s1-only",
            options=RelayMinerRunOptions(cutoff_at_iso=cut_iso, stage1_only=True),
        )
        assert s1_res.stage1_only is True
        assert s1_res.created_event_ids == []
        loaded = await stack["event_svc"].get_event(holder["id"])
        assert loaded is not None and loaded.status == "open"
        assert await stack["event_svc"].list_events_pending_ontology_sync() == []

        # Step 2 命中 [已归属] 提请合并
        m_out = await stack["miner"].mine_next_new_event(
            MineNextNewEventInput(
                run_id="rw2-merge",
                cutoff_at_iso=cut_iso,
                remaining_frozen_ids=[r_merge],
                options=RelayMinerRunOptions(cutoff_at_iso=cut_iso),
            )
        )
        assert m_out.action == "merged_into_existing"
        assert {it.relay_id for it in await stack["event_svc"].list_event_items(holder["id"])} == {r_seed, r_merge}
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_stage2_multiturn_avatar_zero_main_tree_pollution_illegal_ptr_and_cleanup(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """恢复 §4：多轮分身交叉问询、零主树污染、非法 relay_id 指针拒绝与异常退出全关闭分身句柄。"""
    emps = await _seed_employees(isolated_mysql)
    base_time = datetime.now(timezone.utc) - timedelta(hours=3)
    r_seed = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="季度成本拆解核对",
        created_at=base_time,
    )
    art_holder: dict[str, str] = {}
    turns: list[str] = []
    stage2_step = {"n": 0}
    rejected_relay_ptr = {"ok": False}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "submit_stage2_findings" in tool_names:
            if len(turns) == 0:
                turns.append("alice-1")
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "第1问"})
            if len(turns) == 1:
                turns.append("alice-2")
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "第2问"})
            if len(turns) == 2:
                turns.append("bob-1")
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "第3问"})
            if stage2_step["n"] == 0:
                stage2_step["n"] += 1
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {"summary": "成本差异核对", "evidence_refs": [{"relay_id": r_seed, "note": "非法指针"}]},
                )
            if stage2_step["n"] == 1:
                if "已记录脱敏 Stage 2 结论" not in _last_tool_payload(messages):
                    rejected_relay_ptr["ok"] = True
                stage2_step["n"] += 1
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {
                        "summary": "已完成脱敏口径核对。",
                        "stage2_status": "completed",
                        "evidence_refs": [{"artifact_id": art_holder["id"], "note": "核对材料指针"}],
                    },
                )
            return make_finish_completion("Stage 2 完成。")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {"matched_relay_ids": [r_seed], "title": "成本核对", "summary": "发起核对。", "needs_stage2": True},
                )
            return make_finish_completion("done")
        return make_finish_completion("分身已作答。")

    provider = FakeChatProvider([_script for _ in range(40)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        uploaded = await stack["art_svc"].upload_artifact(
            "alice",
            filename="cost-note.txt",
            content_bytes="内部成本口径脱敏材料".encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="internal",
        )
        art_holder["id"] = uploaded.artifact.artifact_id
        await stack["manager"].get_or_open_personal_wisp(emps["alice"])
        await stack["manager"].get_or_open_personal_wisp(emps["bob"])
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM records")
                before = int((await cur.fetchone())[0])

        out = await stack["miner"].mine_next_new_event(
            MineNextNewEventInput(
                run_id="rw2-s2",
                cutoff_at_iso=(datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat(),
                remaining_frozen_ids=[r_seed],
                options=RelayMinerRunOptions(stage2_enabled=True),
            )
        )
        assert out.action == "created_open" and out.stage2_status == "completed"
        assert turns == ["alice-1", "alice-2", "bob-1"]
        assert rejected_relay_ptr["ok"] is True
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM records")
                after = int((await cur.fetchone())[0])
        assert after == before

        pool = FrozenAvatarPool(wisp_manager=stack["manager"], employee_repo=stack["emp_repo"])
        with pytest.raises(RuntimeError, match="boom"):
            async with pool:
                await pool.ask("alice", "q1")
                assert "alice" in pool._sessions
                raise RuntimeError("boom")
        assert pool._sessions == {}
    finally:
        await stack["manager"].close()


def test_cli_relay_miner_and_worker_safety_boundaries(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 CLI run-relay-miner / run-temporal-worker 帮助与 TEMPORAL_ENABLED=false 脱敏拒启。"""
    monkeypatch.delenv("TEMPORAL_ENABLED", raising=False)
    assert cli_main(["run-relay-miner", "--help"]) == 0
    assert cli_main(["run-temporal-worker", "--help"]) == 0
    disabled_env = tmp_path / "disabled.env"
    disabled_env.write_text("TEMPORAL_ENABLED=false\n", encoding="utf-8")
    capsys.readouterr()
    rc = cli_main(["run-relay-miner", "--env-file", str(disabled_env)])
    captured = capsys.readouterr()
    assert rc == 1
    assert "temporal_disabled" in captured.err
    rc_worker = cli_main(["run-temporal-worker", "--env-file", str(disabled_env)])
    captured_w = capsys.readouterr()
    assert rc_worker == 1
    assert "temporal_disabled" in captured_w.err


@pytest.mark.asyncio
async def test_t022_b1_long_sensitive_blocked_across_all_fields_with_sql_extract(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-022 B1：实读敏感长原件后，注入 summary/category/两处 employee_id 均被阻断且 MySQL 零落库。"""
    await _seed_employees(isolated_mysql)
    long_secret = "SYNTHETIC_LONG_SENSITIVE_B1_MARK_99421"
    artifact_text = f"合成敏感材料正文：{long_secret}，仅用于 T-022 脱敏回归验证。"
    assert len(long_secret) <= 64

    base_time = datetime.now(timezone.utc) - timedelta(hours=4)
    cases = [
        ("b1_case_0", "$.bottlenecks[0].summary"),
        ("b1_case_1", "$.bottlenecks[0].category"),
        ("b1_case_2", "$.participants[0].employee_id"),
        ("b1_case_3", "$.bottlenecks[0].employee_id"),
    ]
    relay_ids: dict[str, str] = {}
    for idx, (tag, _json_path) in enumerate(cases):
        relay_ids[tag] = await _insert_relay_with_time(
            isolated_mysql,
            from_employee_id="alice",
            to_employee_id="bob",
            summary=f"核查协作事项 {tag}",
            created_at=base_time + timedelta(minutes=10 * idx),
        )

    art_holder: dict[str, str] = {}
    seen_marker: list[str] = []
    attempted_tags: set[str] = set()
    rejected_tags: list[str] = []

    def _all_user_text(messages: list[dict[str, Any]]) -> str:
        parts: list[str] = []
        for msg in messages:
            if msg.get("role") == "user":
                content = msg.get("content")
                if isinstance(content, str):
                    parts.append(content)
                elif isinstance(content, list):
                    parts.extend(str(p.get("text") or "") for p in content if isinstance(p, dict))
        return "\n".join(parts)

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        user_text = _all_user_text(messages)
        if "submit_stage2_findings" in tool_names:
            matched_tag = next(tag for tag, _ in cases if tag in user_text)
            if not _has_tool_result(messages, "read_employee_artifact_chunk"):
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_holder["id"], "offset": 0, "max_chars": 500},
                )
            if matched_tag not in attempted_tags:
                assert long_secret in _last_tool_payload(messages)
                seen_marker.append(matched_tag)
                attempted_tags.add(matched_tag)
                if matched_tag == "b1_case_0":
                    args = {
                        "summary": "脱敏事件摘要",
                        "bottlenecks": [{"summary": long_secret, "employee_id": "bob", "category": "waiting_reply"}],
                    }
                elif matched_tag == "b1_case_1":
                    args = {
                        "summary": "脱敏事件摘要",
                        "bottlenecks": [{"summary": "等待确认", "employee_id": "bob", "category": long_secret}],
                    }
                elif matched_tag == "b1_case_2":
                    args = {
                        "summary": "脱敏事件摘要",
                        "participants": [{"employee_id": long_secret, "role": "发起人"}],
                    }
                else:
                    args = {
                        "summary": "脱敏事件摘要",
                        "bottlenecks": [{"summary": "等待确认", "employee_id": long_secret, "category": "waiting_reply"}],
                    }
                return make_tool_call_completion("submit_stage2_findings", args)
            # b1_case_1 由 registry.prepare ModelActionRejected 拦截（非 tool 消息），其余由工具执行器失败返回。
            if matched_tag == "b1_case_1":
                feedback = str(messages[-1].get("content") or "")
                assert "参数校验未通过" in feedback
                assert "不在允许值中" in feedback
            else:
                feedback = _last_tool_payload(messages)
            assert "已记录脱敏 Stage 2 结论" not in feedback
            assert long_secret not in feedback
            rejected_tags.append(matched_tag)
            return make_finish_completion("提交被拦截，结束本轮。")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                matched_tag = next(tag for tag, _ in cases if tag in user_text)
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [relay_ids[matched_tag]],
                        "title": f"事件-{matched_tag}",
                        "summary": f"脱敏初稿-{matched_tag}",
                        "needs_stage2": True,
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(80)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        uploaded = await stack["art_svc"].upload_artifact(
            "alice",
            filename="b1-sensitive.txt",
            content_bytes=artifact_text.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_holder["id"] = uploaded.artifact.artifact_id

        result = await stack["miner"].run_local(
            run_id="t022-b1-run",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat(),
                max_events_per_run=10,
                stage2_enabled=True,
            ),
        )
        assert len(result.created_event_ids) == 4
        assert sorted(seen_marker) == [t for t, _ in cases]
        assert sorted(rejected_tags) == [t for t, _ in cases]

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                for tag, json_path in cases:
                    await cur.execute(
                        "SELECT stage2_status, stage2_findings_json, summary, "
                        "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, %s)) "
                        "FROM wisp_events WHERE title = %s",
                        (json_path, f"事件-{tag}"),
                    )
                    row = await cur.fetchone()
                    assert row is not None
                    status_val, raw_findings, summary_val, extracted = row
                    assert status_val == "pending"
                    assert json.loads(raw_findings) == {}
                    assert extracted is None
                    assert long_secret not in (summary_val or "")
                    assert long_secret not in str(raw_findings)
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_t022_b2_short_five_char_sensitive_and_pending_blocked_everywhere(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-022 B2：SealedTextGuard 单元特性 + 5 字 sensitive/pending 原件及 4 字 ASCII 注入全出口拦截。"""
    from app.agent.relay_miner.tool.stage2_tools import SealedTextGuard

    # Part A：SealedTextGuard 单元测试（NFKC、单字精确、2..11 字短原件、短行、6..7 位短码、合并防伪短尾块）
    g_nfkc = SealedTextGuard()
    g_nfkc.register_chunk("alice", "a1", offset=0, content_chunk="Ａ７－９")
    g_nfkc.register_chunk("alice", "a2", offset=0, content_chunk="Ｋ９＿８８２１")
    assert g_nfkc.has_features() is True
    assert g_nfkc.find_leak(["a7-9"]) is True
    assert g_nfkc.find_leak(["泄露Ａ７－９"]) is True
    assert g_nfkc.find_leak(["k9_8821"]) is True
    assert g_nfkc.find_leak(["引用 K9_8821"]) is True
    assert g_nfkc.find_leak(["普通脱敏摘要"]) is False

    g_single = SealedTextGuard()
    g_single.register_chunk("alice", "s1", offset=0, content_chunk="秘")
    assert g_single.has_features() is True
    assert g_single.find_leak(["秘"]) is True
    assert g_single.find_leak(["  秘  "]) is True
    assert g_single.find_leak(["保密口径说明"]) is False

    g_multiline = SealedTextGuard()
    g_multiline.register_chunk(
        "alice",
        "m1",
        offset=0,
        content_chunk="第一行正常超过十二个字的长度文本\n内部代号\n参考 XY-409 与 abcdef 说明",
    )
    assert g_multiline.has_features() is True
    assert g_multiline.find_leak(["内部代号"]) is True
    assert g_multiline.find_leak(["第一行正常超过十二个字的"]) is True
    assert g_multiline.find_leak(["xy-409"]) is True
    assert g_multiline.find_leak(["abcdef"]) is False

    g_blank = SealedTextGuard()
    g_blank.register_chunk("alice", "b0", offset=0, content_chunk="   \n\t  ")
    assert g_blank.has_features() is False

    g_merge = SealedTextGuard()
    g_merge.register_chunk("alice", "mg", offset=20, content_chunk="尾块")
    assert g_merge.find_leak(["尾块"]) is True
    g_merge.register_chunk("alice", "mg", offset=0, content_chunk="这是一段超过十二个字符的长敏感原件前缀的")
    assert g_merge.find_leak(["尾块"]) is False
    assert g_merge.find_leak(["的长敏感原件前缀的尾块"]) is False
    assert g_merge.find_leak(["段超过十二个字符的长敏感"]) is True

    # Part B：真实 run_local + AgentRuntime + 隔离 MySQL 全路径回归
    await _seed_employees(isolated_mysql)
    short_targets = [
        ("sens5", "绝密底价单", "sensitive"),
        ("pend5", "未审报价单", "internal"),
    ]
    injection_fields = [
        ("bottleneck_summary", "$.bottlenecks[0].summary"),
        ("evidence_note", "$.evidence_refs[0].note"),
        ("evidence_summary", "$.evidence_refs[0].summary"),
        ("top_summary", None),
        ("open_question", "$.open_questions[0]"),
        ("guidance_topic", None),
        ("guidance_text", None),
        ("guidance_source", None),
    ]
    base_time = datetime.now(timezone.utc) - timedelta(hours=6)
    relay_plan: list[tuple[str, str, str, str, str | None]] = []
    idx_seq = 0
    for kind, secret_text, _sens in short_targets:
        for field_key, json_path in injection_fields:
            tag = f"b2_{kind}_{field_key}"
            rid = await _insert_relay_with_time(
                isolated_mysql,
                from_employee_id="alice",
                to_employee_id="bob",
                summary=f"短原件回归 {tag}",
                created_at=base_time + timedelta(minutes=5 * idx_seq),
            )
            relay_plan.append((tag, rid, kind, secret_text, json_path))
            idx_seq += 1

    # 额外 1 条 Stage 2 测 4 字符 ASCII 短敏感原件注入 slot_tag
    slot_secret = "Q9K7"
    r_slot = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="短原件回归 b2_slot_tag",
        created_at=base_time + timedelta(minutes=5 * idx_seq),
    )
    # 额外 1 条 Step 1 暂存事件测 5 字敏感原件注入 closure_verdict.reason
    r_closure = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="待核实闭环事件",
        created_at=base_time - timedelta(minutes=30),
    )

    art_ids: dict[str, str] = {}
    blocked_counter = {"stage2": 0, "guidance": 0, "slot": 0, "closure": 0}
    guidance_step_by_tag: dict[str, int] = {}

    def _all_user_text(messages: list[dict[str, Any]]) -> str:
        parts: list[str] = []
        for msg in messages:
            if msg.get("role") == "user":
                content = msg.get("content")
                if isinstance(content, str):
                    parts.append(content)
                elif isinstance(content, list):
                    parts.extend(str(p.get("text") or "") for p in content if isinstance(p, dict))
        return "\n".join(parts)

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        user_text = _all_user_text(messages)

        if "submit_closure_verdict" in tool_names:
            counts = _called_tool_counts(messages)
            if counts.get("consult_employee_avatar", 0) == 0:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "alice", "question": "根确认？"})
            if counts.get("consult_employee_avatar", 0) == 1:
                return make_tool_call_completion("consult_employee_avatar", {"employee_id": "bob", "question": "叶确认？"})
            if not _has_tool_result(messages, "read_employee_artifact_chunk"):
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_ids["sens5"], "offset": 0, "max_chars": 200},
                )
            if not _has_tool_result(messages, "submit_closure_verdict"):
                assert "绝密底价单" in _last_tool_payload(messages)
                return make_tool_call_completion(
                    "submit_closure_verdict",
                    {
                        "decision": "confirmed_done",
                        "root_confirmed": True,
                        "leaf_all_clear": True,
                        "reason": "核实提及绝密底价单",
                    },
                )
            fb = _last_tool_payload(messages)
            assert "已记录结案裁定" not in fb
            assert "绝密底价单" not in fb
            blocked_counter["closure"] += 1
            return make_finish_completion("裁定被拦截。")

        if "submit_stage2_findings" in tool_names:
            if "b2_slot_tag" in user_text:
                if not _has_tool_result(messages, "read_employee_artifact_chunk"):
                    return make_tool_call_completion(
                        "read_employee_artifact_chunk",
                        {"employee_id": "alice", "artifact_id": art_ids["slot4"], "offset": 0, "max_chars": 200},
                    )
                if not _has_tool_result(messages, "leave_scoped_guidance_note"):
                    assert slot_secret in _last_tool_payload(messages)
                    return make_tool_call_completion(
                        "leave_scoped_guidance_note",
                        {
                            "employee_id": "alice",
                            "slot_tag": f"s_{slot_secret}",
                            "topic": "常规提醒",
                            "guidance_text": "请确认进度。",
                        },
                    )
                fb = _last_tool_payload(messages)
                assert "已记录跟进小纸条" not in fb and slot_secret not in fb
                blocked_counter["slot"] += 1
                return make_finish_completion("小纸条 slot_tag 拦截。")

            tag, _rid, kind, secret_text, _jpath = next(item for item in relay_plan if item[0] in user_text)
            if not _has_tool_result(messages, "read_employee_artifact_chunk"):
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_ids[kind], "offset": 0, "max_chars": 200},
                )
            if tag.endswith(("_guidance_topic", "_guidance_text", "_guidance_source")):
                if not _has_tool_result(messages, "leave_scoped_guidance_note"):
                    assert secret_text in _last_tool_payload(messages)
                    if tag.endswith("_guidance_topic"):
                        g_args = {"employee_id": "alice", "slot_tag": "t1", "topic": secret_text, "guidance_text": "正常正文"}
                    elif tag.endswith("_guidance_text"):
                        g_args = {"employee_id": "alice", "slot_tag": "t2", "topic": "正常主题", "guidance_text": f"核对{secret_text}"}
                    else:
                        g_args = {
                            "employee_id": "alice",
                            "slot_tag": "t3",
                            "topic": "正常主题",
                            "guidance_text": "正常正文",
                            "source_summary": f"来源{secret_text}",
                        }
                    return make_tool_call_completion("leave_scoped_guidance_note", g_args)
                fb = _last_tool_payload(messages)
                assert "已记录跟进小纸条" not in fb and secret_text not in fb
                blocked_counter["guidance"] += 1
                return make_finish_completion("小纸条敏感字段已拦截。")

            if not _has_tool_result(messages, "submit_stage2_findings"):
                assert secret_text in _last_tool_payload(messages)
                if tag.endswith("_bottleneck_summary"):
                    args = {
                        "summary": "脱敏摘要",
                        "bottlenecks": [{"summary": secret_text, "employee_id": "bob", "category": "waiting_reply"}],
                    }
                elif tag.endswith("_evidence_note"):
                    args = {
                        "summary": "脱敏摘要",
                        "evidence_refs": [{"artifact_id": art_ids[kind], "note": secret_text}],
                    }
                elif tag.endswith("_evidence_summary"):
                    args = {
                        "summary": "脱敏摘要",
                        "evidence_refs": [{"artifact_id": art_ids[kind], "summary": secret_text}],
                    }
                elif tag.endswith("_top_summary"):
                    args = {"summary": f"结论涉及{secret_text}"}
                else:
                    args = {"summary": "脱敏摘要", "open_questions": [f"是否已处理{secret_text}？"]}
                return make_tool_call_completion("submit_stage2_findings", args)
            fb = _last_tool_payload(messages)
            assert "已记录脱敏 Stage 2 结论" not in fb and secret_text not in fb
            blocked_counter["stage2"] += 1
            return make_finish_completion("已拦截短原件提交。")

        if "submit_trace_result" in tool_names:
            if "向下延伸" in user_text:
                if not _has_tool_result(messages, "submit_trace_result"):
                    return make_tool_call_completion("submit_trace_result", {"matched_relay_ids": []})
                return make_finish_completion("done")
            if not _has_tool_result(messages, "submit_trace_result"):
                if "b2_slot_tag" in user_text:
                    return make_tool_call_completion(
                        "submit_trace_result",
                        {"matched_relay_ids": [r_slot], "title": "事件-b2_slot_tag", "summary": "脱敏初稿", "needs_stage2": True},
                    )
                tag, rid, _k, _s, _j = next(item for item in relay_plan if item[0] in user_text)
                return make_tool_call_completion(
                    "submit_trace_result",
                    {"matched_relay_ids": [rid], "title": f"事件-{tag}", "summary": "脱敏初稿", "needs_stage2": True},
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(240)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        for kind, secret_text, sens_level in short_targets:
            up = await stack["art_svc"].upload_artifact(
                "alice",
                filename=f"{kind}.txt",
                content_bytes=secret_text.encode("utf-8"),
                mime_type="text/plain",
                sensitivity_level=sens_level,
            )
            assert up.artifact.visibility == "private"
            art_ids[kind] = up.artifact.artifact_id
        up_slot = await stack["art_svc"].upload_artifact(
            "alice",
            filename="slot4.txt",
            content_bytes=slot_secret.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_ids["slot4"] = up_slot.artifact.artifact_id

        staging = await stack["event_svc"].create_event(
            title="闭环核实短原件测试",
            summary="初始脱敏摘要",
            items=[EventItemInput(relay_id=r_closure, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="skipped",
        )

        result = await stack["miner"].run_local(
            run_id="t022-b2-run",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat(),
                max_events_per_run=20,
                stage2_enabled=True,
            ),
        )
        assert len(result.created_event_ids) == len(relay_plan) + 1
        assert blocked_counter == {"stage2": 10, "guidance": 6, "slot": 1, "closure": 1}

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                # 核实事件未误归档
                await cur.execute("SELECT status, closure_check_json FROM wisp_events WHERE event_id = %s", (staging.event.event_id,))
                s_status, s_check = await cur.fetchone()
                assert s_status != "done"
                assert "绝密底价单" not in str(s_check)

                # 所有 Stage 2 事件均维持 pending / {} / 零原文
                for tag, _rid, _kind, secret_text, json_path in relay_plan:
                    if json_path is not None:
                        await cur.execute(
                            "SELECT stage2_status, stage2_findings_json, summary, "
                            "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, %s)) "
                            "FROM wisp_events WHERE title = %s",
                            (json_path, f"事件-{tag}"),
                        )
                        status_val, raw_findings, summary_val, extracted = await cur.fetchone()
                        assert extracted is None
                    else:
                        await cur.execute(
                            "SELECT stage2_status, stage2_findings_json, summary "
                            "FROM wisp_events WHERE title = %s",
                            (f"事件-{tag}",),
                        )
                        status_val, raw_findings, summary_val = await cur.fetchone()
                    assert status_val == "pending"
                    assert json.loads(raw_findings) == {}
                    assert secret_text not in (summary_val or "")
                    assert secret_text not in str(raw_findings)

                await cur.execute("SELECT COUNT(*) FROM wisp_guidance_notes")
                assert int((await cur.fetchone())[0]) == 0
                await cur.execute("SELECT title, summary, stage2_findings_json FROM wisp_events")
                for row_title, row_summary, row_findings in await cur.fetchall():
                    blob = f"{row_title}\n{row_summary}\n{row_findings}"
                    assert "绝密底价单" not in blob
                    assert "未审报价单" not in blob
                    assert slot_secret not in blob
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_t022_persistence_boundary_direct_guard_and_temporal_exception_redaction(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-022：_persist_stage2_submission 直检（非法枚举/未知员工/短长泄露/兼容 dep）与 Temporal 历史零原文。"""
    from app.agent.relay_miner.tool.stage2_tools import SealedTextGuard

    await _seed_employees(isolated_mysql)
    long_secret = "SYNTHETIC_BOUNDARY_LEAK_77312"
    short_secret = "绝密底价单"
    relay_id = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="持久化边界核验",
        created_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )
    provider = FakeChatProvider([])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        ev = (
            await stack["event_svc"].create_event(
                title="边界事件",
                summary="初始脱敏摘要",
                items=[EventItemInput(relay_id=relay_id, role_in_event="root_seed", hop_order=0)],
                status="open",
                stage2_status="pending",
            )
        ).event
        guard = SealedTextGuard()
        guard.register_chunk("alice", "a-long", offset=0, content_chunk=f"敏感正文 {long_secret}")
        guard.register_chunk("alice", "a-short", offset=0, content_chunk=short_secret)
        art_uuid = new_uuid_v4()

        tampered_cases = [
            Stage2Submission(
                summary="合法摘要",
                findings={"bottlenecks": [{"summary": "等待", "category": long_secret}]},
                sealed_guard=guard,
                submitted=True,
            ),
            Stage2Submission(
                summary="合法摘要",
                findings={"participants": [{"employee_id": long_secret, "role": "发起"}]},
                sealed_guard=guard,
                submitted=True,
            ),
            Stage2Submission(
                summary="合法摘要",
                findings={"bottlenecks": [{"summary": "等待", "employee_id": long_secret, "category": "waiting_reply"}]},
                sealed_guard=guard,
                submitted=True,
            ),
            Stage2Submission(
                summary="合法摘要",
                findings={"open_questions": [f"是否包含{long_secret}"]},
                sealed_guard=guard,
                submitted=True,
            ),
            Stage2Submission(
                summary=f"摘要泄露{short_secret}",
                findings={"bottlenecks": [{"summary": "等待确认", "employee_id": "bob", "category": "dep"}]},
                sealed_guard=guard,
                submitted=True,
            ),
            Stage2Submission(
                summary="合法摘要",
                findings={"evidence_refs": [{"artifact_id": art_uuid, "note": short_secret}]},
                sealed_guard=guard,
                submitted=True,
            ),
        ]

        for tampered in tampered_cases:
            with pytest.raises(ValueError) as exc_info:
                await stack["miner"]._persist_stage2_submission(ev, tampered)
            assert long_secret not in str(exc_info.value)
            assert short_secret not in str(exc_info.value)
            assert tampered.submitted is False

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT stage2_status, stage2_findings_json FROM wisp_events WHERE event_id = %s",
                    (ev.event_id,),
                )
                s_status, s_findings = await cur.fetchone()
                assert s_status == "pending"
                assert json.loads(s_findings) == {}

        # Temporal Activity 异常包装：非重试 + 异常与历史 protobuf/base64 零合成原文
        attempts = {"mine": 0}

        @activity.defn(name=FREEZE_SNAPSHOT_ACTIVITY)
        async def _act_freeze(req: FreezeSnapshotInput) -> FreezeSnapshotOutput:
            return FreezeSnapshotOutput(
                run_id=req.run_id,
                cutoff_at_iso=req.cutoff_at_iso,
                frozen_relay_ids=[relay_id],
                staging_event_ids=[],
            )

        @activity.defn(name=VERIFY_STAGING_EVENT_ACTIVITY)
        async def _act_verify(req: VerifyStagingEventInput) -> VerifyStagingEventOutput:
            return VerifyStagingEventOutput(event_id=req.event_id, decision="skip_terminal", skipped_avatar=True)

        @activity.defn(name=SWEEP_OR_EXTEND_EVENT_ACTIVITY)
        async def _act_sweep(req: SweepOrExtendEventInput) -> SweepOrExtendEventOutput:
            return SweepOrExtendEventOutput(event_id=req.event_id, action="checked_only", final_status="open")

        @activity.defn(name=MINE_NEXT_NEW_EVENT_ACTIVITY)
        async def _act_mine(_req: MineNextNewEventInput) -> MineNextNewEventOutput:
            attempts["mine"] += 1
            bad_sub = Stage2Submission(
                summary="合法摘要",
                findings={"participants": [{"employee_id": long_secret, "role": "发起"}]},
                sealed_guard=guard,
                submitted=True,
            )
            await _run_redacted_activity(stack["miner"]._persist_stage2_submission(ev, bad_sub))
            return MineNextNewEventOutput(seed_relay_id=relay_id, event_id=None, action="empty", remaining_frozen_ids=[])

        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="wisp-t022-redact-queue",
                workflows=[RelayMiningWorkflow],
                activities=[_act_freeze, _act_verify, _act_sweep, _act_mine],
            ):
                handle = await env.client.start_workflow(
                    RelayMiningWorkflow.run,
                    RelayMiningWorkflowInput(
                        run_id="t022-redact-wf",
                        options=RelayMinerRunOptions(cutoff_at_iso=datetime.now(timezone.utc).isoformat()),
                    ),
                    id="wisp-t022-redact-wf",
                    task_queue="wisp-t022-redact-queue",
                )
                with pytest.raises(Exception) as wf_exc:
                    await handle.result()
                assert long_secret not in str(wf_exc.value)
                assert short_secret not in str(wf_exc.value)
                history = await handle.fetch_history()
                decoded = _decode_temporal_history_all_strings(history)
                assert long_secret not in decoded
                assert short_secret not in decoded
        assert attempts["mine"] == 1

        # 兼容性正例：category="dep" 配合真实员工与脱敏内容可通过最终持久化边界
        valid_dep = Stage2Submission(
            summary="依赖上游排期确认（已脱敏）。",
            findings={
                "participants": [{"employee_id": "alice", "role": "发起人"}],
                "bottlenecks": [{"summary": "等待排期确认", "employee_id": "bob", "category": "dep"}],
                "evidence_refs": [{"artifact_id": art_uuid, "note": "仅保留材料引用"}],
            },
            stage2_status="completed",
            sealed_guard=guard,
            submitted=True,
        )
        updated = await stack["miner"]._persist_stage2_submission(ev, valid_dep)
        assert updated.stage2_status == "completed"
        assert updated.stage2_findings["bottlenecks"][0]["category"] == "dep"
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
async def test_t022_sanitized_positive_flow_after_reading_long_and_short_sensitive_artifacts(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-022 正例：同一真实链路实读长敏感原件 + 5 字短敏感原件后，合规脱敏提交可成功落库。"""
    await _seed_employees(isolated_mysql)
    long_secret = "SYNTHETIC_POS_LONG_MARKER_55201"
    short_secret = "绝密底价单"
    r_seed = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="季度采购窗口对齐",
        created_at=datetime.now(timezone.utc) - timedelta(hours=2),
    )
    art_ids: dict[str, str] = {}
    read_seen = {"long": False, "short": False}

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "submit_stage2_findings" in tool_names:
            read_count = _called_tool_counts(messages).get("read_employee_artifact_chunk", 0)
            if read_count == 0:
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_ids["long"], "offset": 0, "max_chars": 300},
                )
            if read_count == 1:
                assert long_secret in _last_tool_payload(messages)
                read_seen["long"] = True
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_ids["short"], "offset": 0, "max_chars": 100},
                )
            if not _has_tool_result(messages, "submit_stage2_findings"):
                assert short_secret in _last_tool_payload(messages)
                read_seen["short"] = True
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {
                        "summary": "各方已核对采购时间窗口，待确认审批排期。",
                        "stage2_status": "completed",
                        "participants": [
                            {"employee_id": "alice", "role": "发起人", "info_delta": "明确时间要求"},
                            {"employee_id": "bob", "role": "协同方", "info_delta": "补齐依赖说明"},
                        ],
                        "bottlenecks": [
                            {
                                "summary": "等待审批方答复最终窗口",
                                "employee_id": "bob",
                                "category": "waiting_reply",
                            }
                        ],
                        "evidence_refs": [
                            {"artifact_id": art_ids["long"], "note": "已定位背景说明材料"},
                            {"artifact_id": art_ids["short"], "note": "已定位核算引用材料"},
                        ],
                        "open_questions": ["最终确认日期为何时？"],
                    },
                )
            assert "已记录脱敏 Stage 2 结论" in _last_tool_payload(messages)
            return make_finish_completion("Stage 2 脱敏完成。")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {"matched_relay_ids": [r_seed], "title": "采购窗口对齐", "summary": "发起对齐。", "needs_stage2": True},
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        up_long = await stack["art_svc"].upload_artifact(
            "alice",
            filename="pos-long.txt",
            content_bytes=f"背景材料含 {long_secret} 说明。".encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        up_short = await stack["art_svc"].upload_artifact(
            "alice",
            filename="pos-short.txt",
            content_bytes=short_secret.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_ids["long"] = up_long.artifact.artifact_id
        art_ids["short"] = up_short.artifact.artifact_id

        result = await stack["miner"].run_local(
            run_id="t022-pos-run",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat(),
                stage2_enabled=True,
            ),
        )
        assert len(result.created_event_ids) == 1
        assert read_seen == {"long": True, "short": True}

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT stage2_status, summary, stage2_findings_json, "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.bottlenecks[0].category')), "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.participants[0].employee_id')), "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.bottlenecks[0].employee_id')), "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.evidence_refs[0].artifact_id')), "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.evidence_refs[1].artifact_id')) "
                    "FROM wisp_events WHERE event_id = %s",
                    (result.created_event_ids[0],),
                )
                row = await cur.fetchone()
                assert row is not None
                status_val, summary_val, raw_findings, cat_val, p0_emp, b0_emp, ev0_aid, ev1_aid = row
                assert status_val == "completed"
                assert summary_val == "各方已核对采购时间窗口，待确认审批排期。"
                assert cat_val == "waiting_reply"
                assert p0_emp == "alice"
                assert b0_emp == "bob"
                assert ev0_aid == art_ids["long"]
                assert ev1_aid == art_ids["short"]
                blob = f"{summary_val}\n{raw_findings}"
                assert long_secret not in blob
                assert short_secret not in blob
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reject_kind",
    ["unknown_employee", "short_secret_summary", "invalid_category_enum"],
)
async def test_t022_r1_consecutive_submit_rejection_invalidates_prior_staged_submission(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    reject_kind: str,
) -> None:
    """T-022 R1：实读 5 字敏感原件并先合规暂存首版后，第二次提交被拒并直接 finish_task，须撤销旧态保持 False/pending/{}。"""
    await _seed_employees(isolated_mysql)
    short_secret = "绝密底价单"
    fake_emp_id = "ghost_emp_r1_999"
    r_seed = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="R1 连续提交核验",
        created_at=datetime.now(timezone.utc) - timedelta(hours=2),
    )
    art_holder: dict[str, str] = {}
    stage2_step = {"n": 0}
    captured_subs: list[Stage2Submission] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "submit_stage2_findings" in tool_names:
            step = stage2_step["n"]
            if step == 0:
                stage2_step["n"] = 1
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_holder["id"], "offset": 0, "max_chars": 100},
                )
            if step == 1:
                assert short_secret in _last_tool_payload(messages)
                stage2_step["n"] = 2
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {
                        "summary": "首版脱敏",
                        "stage2_status": "completed",
                        "participants": [{"employee_id": "alice", "role": "发起人"}],
                    },
                )
            if step == 2:
                assert "已记录脱敏 Stage 2 结论" in _last_tool_payload(messages)
                stage2_step["n"] = 3
                if reject_kind == "unknown_employee":
                    bad_args: dict[str, Any] = {
                        "summary": "修订脱敏",
                        "participants": [{"employee_id": fake_emp_id, "role": "发起人"}],
                    }
                elif reject_kind == "short_secret_summary":
                    bad_args = {
                        "summary": short_secret,
                        "participants": [{"employee_id": "alice", "role": "发起人"}],
                    }
                else:
                    bad_args = {
                        "summary": "修订脱敏",
                        "bottlenecks": [{"summary": "等待答复", "employee_id": "bob", "category": short_secret}],
                    }
                return make_tool_call_completion("submit_stage2_findings", bad_args)
            if reject_kind == "invalid_category_enum":
                feedback = str(messages[-1].get("content") or "")
                assert "参数校验未通过" in feedback
                assert "不在允许值中" in feedback
            else:
                feedback = _last_tool_payload(messages)
            assert "已记录脱敏 Stage 2 结论" not in feedback
            assert short_secret not in feedback
            assert fake_emp_id not in feedback
            return make_finish_completion("第二次提交被拒，结束本轮。")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_seed],
                        "title": "R1 连续提交事件",
                        "summary": "初始事件脱敏摘要",
                        "needs_stage2": True,
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        uploaded = await stack["art_svc"].upload_artifact(
            "alice",
            filename="r1-short.txt",
            content_bytes=short_secret.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_holder["id"] = uploaded.artifact.artifact_id

        orig_run_stage2 = stack["miner"]._run_stage2_investigator

        async def _capture_stage2(*args: Any, **kwargs: Any) -> Stage2Submission:
            sub = await orig_run_stage2(*args, **kwargs)
            captured_subs.append(sub)
            return sub

        stack["miner"]._run_stage2_investigator = _capture_stage2  # type: ignore[method-assign]

        result = await stack["miner"].run_local(
            run_id=f"t022-r1-{reject_kind}",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat(),
                stage2_enabled=True,
            ),
        )
        assert len(result.created_event_ids) == 1
        assert len(captured_subs) == 1
        assert captured_subs[0].submitted is False
        assert captured_subs[0].summary == ""
        assert captured_subs[0].findings == {}
        assert result.stage2_completed_count == 0

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT stage2_status, stage2_findings_json, summary, "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.participants[0].employee_id')) "
                    "FROM wisp_events WHERE event_id = %s",
                    (result.created_event_ids[0],),
                )
                status_val, raw_findings, summary_val, p0_emp = await cur.fetchone()
                assert status_val == "pending"
                assert json.loads(raw_findings) == {}
                assert summary_val == "初始事件脱敏摘要"
                assert p0_emp is None
                assert short_secret not in f"{summary_val}\n{raw_findings}"
                assert fake_emp_id not in f"{summary_val}\n{raw_findings}"

                await cur.execute("SELECT COUNT(*) FROM wisp_guidance_notes")
                assert int((await cur.fetchone())[0]) == 0
    finally:
        await stack["manager"].close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reject_kind",
    ["invalid_category_enum", "short_secret_summary"],
)
async def test_t022_r1_resubmit_after_rejection_persists_latest_valid_only(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    reject_kind: str,
) -> None:
    """T-022 R1 正例：首版暂存 → 第二次被拒撤销 → 第三次纠正并合规提交，仅最后合规终版落库为 completed。"""
    await _seed_employees(isolated_mysql)
    short_secret = "绝密底价单"
    r_seed = await _insert_relay_with_time(
        isolated_mysql,
        from_employee_id="alice",
        to_employee_id="bob",
        summary="R1 纠正重提核验",
        created_at=datetime.now(timezone.utc) - timedelta(hours=2),
    )
    art_holder: dict[str, str] = {}
    stage2_step = {"n": 0}
    captured_subs: list[Stage2Submission] = []

    def _script(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        tool_names = _tool_names_in(tools)
        if "submit_stage2_findings" in tool_names:
            step = stage2_step["n"]
            if step == 0:
                stage2_step["n"] = 1
                return make_tool_call_completion(
                    "read_employee_artifact_chunk",
                    {"employee_id": "alice", "artifact_id": art_holder["id"], "offset": 0, "max_chars": 100},
                )
            if step == 1:
                assert short_secret in _last_tool_payload(messages)
                stage2_step["n"] = 2
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {
                        "summary": "首版脱敏",
                        "stage2_status": "completed",
                        "participants": [{"employee_id": "alice", "role": "发起人"}],
                    },
                )
            if step == 2:
                assert "已记录脱敏 Stage 2 结论" in _last_tool_payload(messages)
                stage2_step["n"] = 3
                if reject_kind == "invalid_category_enum":
                    bad_args: dict[str, Any] = {
                        "summary": "修订脱敏",
                        "bottlenecks": [{"summary": "等待答复", "employee_id": "bob", "category": short_secret}],
                    }
                else:
                    bad_args = {
                        "summary": short_secret,
                        "participants": [{"employee_id": "alice", "role": "发起人"}],
                    }
                return make_tool_call_completion("submit_stage2_findings", bad_args)
            if step == 3:
                if reject_kind == "invalid_category_enum":
                    feedback = str(messages[-1].get("content") or "")
                    assert "参数校验未通过" in feedback
                else:
                    feedback = _last_tool_payload(messages)
                assert "已记录脱敏 Stage 2 结论" not in feedback
                assert short_secret not in feedback
                stage2_step["n"] = 4
                return make_tool_call_completion(
                    "submit_stage2_findings",
                    {
                        "summary": "终版合规脱敏结论",
                        "stage2_status": "completed",
                        "participants": [{"employee_id": "bob", "role": "协同方"}],
                        "bottlenecks": [{"summary": "等待答复", "employee_id": "bob", "category": "waiting_reply"}],
                        "evidence_refs": [{"artifact_id": art_holder["id"], "note": "合规指针"}],
                    },
                )
            assert "已记录脱敏 Stage 2 结论" in _last_tool_payload(messages)
            return make_finish_completion("终版已提交。")
        if "submit_trace_result" in tool_names:
            if not _has_tool_result(messages, "submit_trace_result"):
                return make_tool_call_completion(
                    "submit_trace_result",
                    {
                        "matched_relay_ids": [r_seed],
                        "title": "R1 纠正重提事件",
                        "summary": "初始事件脱敏摘要",
                        "needs_stage2": True,
                    },
                )
            return make_finish_completion("done")
        return make_finish_completion("ok")

    provider = FakeChatProvider([_script for _ in range(30)])
    stack = _build_stack(isolated_mysql, tmp_path, provider)
    try:
        uploaded = await stack["art_svc"].upload_artifact(
            "alice",
            filename="r1-resubmit.txt",
            content_bytes=short_secret.encode("utf-8"),
            mime_type="text/plain",
            sensitivity_level="sensitive",
        )
        art_holder["id"] = uploaded.artifact.artifact_id

        orig_run_stage2 = stack["miner"]._run_stage2_investigator

        async def _capture_stage2(*args: Any, **kwargs: Any) -> Stage2Submission:
            sub = await orig_run_stage2(*args, **kwargs)
            captured_subs.append(sub)
            return sub

        stack["miner"]._run_stage2_investigator = _capture_stage2  # type: ignore[method-assign]

        result = await stack["miner"].run_local(
            run_id=f"t022-r1-resub-{reject_kind}",
            options=RelayMinerRunOptions(
                cutoff_at_iso=(datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat(),
                stage2_enabled=True,
            ),
        )
        assert len(result.created_event_ids) == 1
        assert len(captured_subs) == 1
        assert captured_subs[0].submitted is True
        assert result.stage2_completed_count == 1

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT stage2_status, summary, stage2_findings_json, "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.participants[0].employee_id')), "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.bottlenecks[0].category')), "
                    "JSON_UNQUOTE(JSON_EXTRACT(stage2_findings_json, '$.evidence_refs[0].artifact_id')) "
                    "FROM wisp_events WHERE event_id = %s",
                    (result.created_event_ids[0],),
                )
                status_val, summary_val, raw_findings, p0_emp, cat_val, ev0_aid = await cur.fetchone()
                assert status_val == "completed"
                assert summary_val == "终版合规脱敏结论"
                assert p0_emp == "bob"
                assert cat_val == "waiting_reply"
                assert ev0_aid == art_holder["id"]
                assert short_secret not in f"{summary_val}\n{raw_findings}"

                await cur.execute("SELECT COUNT(*) FROM wisp_guidance_notes")
                assert int((await cur.fetchone())[0]) == 0
    finally:
        await stack["manager"].close()
