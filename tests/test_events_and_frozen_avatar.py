"""T-019 综合验收：动态迁移 2× 幂等、事件台账生命周期、冻结快照截断、多轮冻结分身（6 工具含 4A）、后台直写小纸条与选项 A 消费闭环。"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncmy
import pytest
from agent_core import ToolRegistry, schema_sql
from agent_core.core.tool.hooks import ToolHookContext

from app.agent.wisp import WispAgentManager
from app.agent.wisp.tool import build_background_guidance_tools
from app.config import PROJECT_ROOT, Settings, load_raw_env, load_settings
from app.config.app import AppSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    EventItemInput,
    PolicyViolationError,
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
from app.service.errors import BusinessConflictError, InvalidInputError
from app.service import (
    ArtifactService,
    EventService,
    GuidanceNoteService,
    RelayService,
    WorkNoteService,
)
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_OLD_6_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS wisp_employees (
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    display_name VARCHAR(128) NOT NULL,
    aliases_json JSON NOT NULL,
    department VARCHAR(128) NOT NULL DEFAULT '',
    title VARCHAR(128) NOT NULL DEFAULT '',
    auth_subject VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
    wisp_tree_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    voice_dnd TINYINT(1) NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (employee_id),
    UNIQUE KEY uk_wisp_employees_auth_subject (auth_subject),
    UNIQUE KEY uk_wisp_employees_wisp_tree_id (wisp_tree_id),
    KEY idx_wisp_employees_lookup (status, department, display_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS wisp_artifacts (
    artifact_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    storage_uri VARCHAR(512) NOT NULL,
    filename VARCHAR(255) NOT NULL,
    mime_type VARCHAR(128) NOT NULL,
    size_bytes BIGINT UNSIGNED NOT NULL,
    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL,
    sensitivity_level VARCHAR(32) NOT NULL DEFAULT 'unclassified',
    approval_status VARCHAR(32) NOT NULL DEFAULT 'pending',
    withdrawn_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (artifact_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS wisp_work_notes (
    note_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    source_task_id VARCHAR(64) COLLATE utf8mb4_bin NULL,
    source_message_id VARCHAR(128) COLLATE utf8mb4_bin NULL,
    idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    category VARCHAR(64) NOT NULL,
    relative_path VARCHAR(512) NOT NULL,
    active_path VARCHAR(512) GENERATED ALWAYS AS (IF(withdrawn_at IS NULL, relative_path, NULL)) STORED,
    title VARCHAR(200) NOT NULL DEFAULT '',
    description VARCHAR(500) NOT NULL DEFAULT '',
    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
    size_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    line_count INT UNSIGNED NOT NULL DEFAULT 0,
    tags_json JSON NOT NULL,
    visibility VARCHAR(32) NOT NULL DEFAULT 'private',
    supersedes_note_id CHAR(36) COLLATE utf8mb4_bin NULL,
    withdrawn_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (note_id),
    UNIQUE KEY uk_wisp_work_notes_idem (employee_id, idempotency_key),
    UNIQUE KEY uq_work_notes_emp_active_path (employee_id, active_path)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS wisp_relays (
    relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    correlation_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    parent_relay_id CHAR(36) COLLATE utf8mb4_bin NULL,
    from_employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    to_employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    intent VARCHAR(32) NOT NULL,
    hop_count INT NOT NULL DEFAULT 0,
    no_reply_needed TINYINT(1) NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'waiting_reply',
    summary TEXT NOT NULL,
    expected_items_json JSON NOT NULL,
    reply_summary TEXT NULL,
    cited_note_ids_json JSON NOT NULL,
    owner_notified_at DATETIME(6) NULL,
    voice_reminded_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (relay_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS wisp_guidance_notes (
    guidance_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    topic VARCHAR(128) NOT NULL,
    guidance_text TEXT NOT NULL,
    source_summary VARCHAR(500) NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    expires_at DATETIME(6) NULL,
    consumed_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (guidance_id),
    KEY idx_wisp_guidance_employee_status_expires (employee_id, status, expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS wisp_employee_pins (
    pin_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    pin_hash CHAR(64) COLLATE utf8mb4_bin NOT NULL,
    one_time TINYINT(1) NOT NULL DEFAULT 0,
    expires_at DATETIME(6) NULL,
    used_at DATETIME(6) NULL,
    revoked_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (pin_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""


def _strip_sql_comments(script: str) -> str:
    lines = [line for line in script.splitlines() if not line.strip().startswith("--")]
    return "\n".join(lines)


def _split_stmts(script: str) -> list[str]:
    return [stmt.strip() for stmt in _strip_sql_comments(script).split(";") if stmt.strip()]


@pytest.mark.asyncio
async def test_dynamic_migration_002_is_idempotent_on_old_6_table_db() -> None:
    """隔离库从旧 6 表基线连续执行 002 迁移脚本 2 次，验证 100% 幂等与 13 表齐全。"""
    migration_sql_path = (
        PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations" / "002-add-events-and-guidance-event-link.sql"
    )
    assert migration_sql_path.is_file(), f"缺少迁移脚本：{migration_sql_path}"
    migration_stmts = _split_stmts(migration_sql_path.read_text(encoding="utf-8"))

    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password

    temp_db = f"wisp_test_mig_{uuid.uuid4().hex[:10]}"
    conn = await asyncmy.connect(
        host=host,
        port=port,
        user="root",
        password=root_password,
        connect_timeout=5,
        autocommit=True,
    )
    created = False
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"CREATE DATABASE `{temp_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
            created = True
            await cur.execute(f"USE `{temp_db}`")
            for stmt in _split_stmts(schema_sql("mysql")):
                await cur.execute(stmt)
            for stmt in _split_stmts(_OLD_6_TABLE_SQL):
                await cur.execute(stmt)

            # 连续执行 2 次动态迁移
            for _ in range(2):
                for stmt in migration_stmts:
                    await cur.execute(stmt)

            await cur.execute("SHOW TABLES")
            tables = {row[0] for row in await cur.fetchall()}
            assert len(tables) == 13
            assert {"wisp_events", "wisp_event_items"}.issubset(tables)

            await cur.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_guidance_notes'",
                (temp_db,),
            )
            cols = {row[0] for row in await cur.fetchall()}
            assert {"source_event_id", "idempotency_key"}.issubset(cols)

            await cur.execute(
                "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_guidance_notes'",
                (temp_db,),
            )
            idx_names = {row[0] for row in await cur.fetchall()}
            assert {"idx_wisp_guidance_source_event", "uk_wisp_guidance_idem"}.issubset(idx_names)

            await cur.execute(
                "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_events' AND NON_UNIQUE = 0",
                (temp_db,),
            )
            ev_uniq = {row[0] for row in await cur.fetchall()}
            assert "uk_wisp_events_idem" in ev_uniq
    finally:
        if created:
            async with conn.cursor() as cur:
                await cur.execute(f"DROP DATABASE IF EXISTS `{temp_db}`")
        conn.close()


@pytest.mark.asyncio
async def test_event_lifecycle_topology_merge_activity_and_ontology_gate(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """覆盖事件幂等创建、续接重算、awaiting_closure 回切 open、合并溯源、4 源活动探测与 Stage 3 门槛。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=5)
    note_repo = WorkNoteRepository(isolated_mysql)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    event_repo = EventRepository(isolated_mysql)
    event_svc = EventService(event_repo)

    alice = await emp_repo.create(
        employee_id="emp-ev-a", display_name="甲", auth_subject="sub-ev-a", wisp_tree_id="tree-ev-a"
    )
    bob = await emp_repo.create(
        employee_id="emp-ev-b", display_name="乙", auth_subject="sub-ev-b", wisp_tree_id="tree-ev-b"
    )
    carol = await emp_repo.create(
        employee_id="emp-ev-c", display_name="丙", auth_subject="sub-ev-c", wisp_tree_id="tree-ev-c"
    )
    dave = await emp_repo.create(
        employee_id="emp-ev-d", display_name="丁", auth_subject="sub-ev-d", wisp_tree_id="tree-ev-d"
    )

    r1 = await relay_repo.create_outbound(
        owner_employee_id=alice.employee_id,
        to_employee_id=bob.employee_id,
        intent="ask",
        summary="确认排期起点",
    )
    r1_rev = await relay_repo.request_owner_review(
        owner_employee_id=bob.employee_id,
        relay_id=r1.relay_id,
        expected_version=r1.version,
    )
    r1_ans = await relay_repo.resolve_after_owner_confirm(
        owner_employee_id=bob.employee_id,
        relay_id=r1.relay_id,
        expected_version=r1_rev.version,
        reply_summary="需要转交丙评估",
    )
    r2 = await relay_repo.create_outbound(
        owner_employee_id=bob.employee_id,
        to_employee_id=carol.employee_id,
        intent="handoff",
        summary="转交丙评估",
        parent_relay_id=r1_ans.relay_id,
        correlation_id=r1_ans.correlation_id,
    )
    r3 = await relay_repo.create_outbound(
        owner_employee_id=carol.employee_id,
        to_employee_id=dave.employee_id,
        intent="ask",
        summary="丁确认上线窗口",
    )

    # 1. 创建与 creation_idempotency_key 防重
    c1 = await event_svc.create_event(
        title="发版协调链",
        summary="甲向乙问排期",
        items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
        creation_idempotency_key="run-001:seed-r1",
        claimed_by_run_id="run-001",
    )
    assert c1.deduplicated is False
    assert c1.event.root_employee_ids == (alice.employee_id,)
    assert c1.event.leaf_employee_ids == (bob.employee_id,)
    assert c1.event.participant_ids == (alice.employee_id, bob.employee_id)

    c1_dup = await event_svc.create_event(
        title="发版协调链-重复",
        summary="不应新建",
        items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
        creation_idempotency_key="run-001:seed-r1",
        claimed_by_run_id="run-001",
    )
    assert c1_dup.deduplicated is True
    assert c1_dup.event.event_id == c1.event.event_id

    # 2. stage2_findings 更新与版本冲突
    ev = await event_svc.update_stage2_result(
        c1.event.event_id,
        expected_version=c1.event.version,
        stage2_status="completed",
        stage2_findings={"evidence_refs": [], "open_questions": ["确认窗口"]},
    )
    assert ev.stage2_status == "completed" and ev.version == 2
    with pytest.raises(BusinessConflictError):
        await event_svc.update_stage2_result(
            ev.event_id,
            expected_version=1,
            stage2_status="skipped",
            stage2_findings={},
        )

    # 3. 核实切到 awaiting_closure，随后续接 r2 自动回切 open 并重算根/叶
    ev_wait = await event_svc.record_closure_check(
        ev.event_id,
        expected_version=ev.version,
        next_status="awaiting_closure",
        closure_check={
            "root_leaf_activity_watermark": datetime.now(timezone.utc).isoformat(),
            "next_check_after": (datetime.now(timezone.utc) + timedelta(hours=6)).isoformat(),
            "conclusions": {"bob": "待丙答复"},
        },
    )
    assert ev_wait.status == "awaiting_closure" and ev_wait.closed_at is None
    assert await event_svc.list_events_pending_ontology_sync() == []

    appended = await event_svc.append_event(
        ev_wait.event_id,
        expected_version=ev_wait.version,
        items=[EventItemInput(relay_id=r2.relay_id, role_in_event="leaf", hop_order=1)],
        summary="甲->乙->丙",
        claimed_by_run_id="run-002",
    )
    assert appended.reopened is True
    assert appended.event.status == "open"
    assert appended.event.root_employee_ids == (alice.employee_id,)
    assert appended.event.leaf_employee_ids == (carol.employee_id,)

    # 4. 合并第二个事件，源置 merged 且保留明细溯源，目标重算叶节点为 dave
    c2 = await event_svc.create_event(
        title="丁确认子链",
        summary="丙问丁窗口",
        items=[EventItemInput(relay_id=r3.relay_id, role_in_event="root_seed", hop_order=0)],
        creation_idempotency_key="run-002:seed-r3",
    )
    merged_tgt, merged_src = await event_svc.merge_events(
        source_event_id=c2.event.event_id,
        target_event_id=appended.event.event_id,
        source_expected_version=c2.event.version,
        target_expected_version=appended.event.version,
        merged_summary="甲->乙->丙->丁 完整发版协调链",
    )
    assert merged_src.status == "merged" and merged_src.merged_into_event_id == merged_tgt.event_id
    assert len(await event_svc.list_event_items(merged_src.event_id)) == 1
    assert len(await event_svc.list_event_items(merged_tgt.event_id)) == 3
    assert merged_tgt.root_employee_ids == (alice.employee_id,)
    assert merged_tgt.leaf_employee_ids == (dave.employee_id,)
    assert await event_svc.list_events_pending_ontology_sync() == []

    # 5. 正式归档 done -> 进入 Stage 3 增量队列；若同步水位追平则退出
    done_ev = await event_svc.record_closure_check(
        merged_tgt.event_id,
        expected_version=merged_tgt.version,
        next_status="done",
        closure_check={"conclusions": {"alice": "已办结", "dave": "已确认"}},
    )
    assert done_ev.status == "done" and done_ev.closed_at is not None
    pending_sync = await event_svc.list_events_pending_ontology_sync()
    assert [e.event_id for e in pending_sync] == [done_ev.event_id]

    async with isolated_mysql.transaction() as cur:
        await cur.execute(
            "UPDATE wisp_events SET ontology_synced_version = %s WHERE event_id = %s",
            (done_ev.version, done_ev.event_id),
        )
    assert await event_svc.list_events_pending_ontology_sync() == []

    # 搜索接口
    hits = await event_svc.search_active_events("完整发版协调链")
    assert [e.event_id for e in hits] == [done_ev.event_id]
    staging = await event_svc.list_open_staging_events()
    assert all(e.status in {"open", "awaiting_closure"} for e in staging)

    # 6. 四源根/叶活动探测
    t_future = datetime.now(timezone.utc) + timedelta(minutes=1)
    assert await event_svc.has_root_or_leaf_activity_since([alice.employee_id], t_future) is False

    # work_notes
    t_before_note = datetime.now(timezone.utc) - timedelta(seconds=1)
    await note_repo.create_idempotent(
        owner_employee_id=alice.employee_id,
        idempotency_key="act-note-1",
        category="fact",
        relative_path="activity/note-1.md",
        title="补充节点",
        description="补充节点",
        sha256="a" * 64,
        size_bytes=12,
        line_count=1,
        visibility="private",
    )
    assert await event_svc.has_root_or_leaf_activity_since([alice.employee_id], t_before_note) is True

    # guidance consumed_at
    g = await guide_repo.leave_note(owner_employee_id=bob.employee_id, topic="T", guidance_text="G")
    t_before_consume = datetime.now(timezone.utc) - timedelta(seconds=1)
    await guide_repo.mark_consumed(owner_employee_id=bob.employee_id, guidance_id=g.guidance_id, expected_version=g.version)
    assert await event_svc.has_root_or_leaf_activity_since([bob.employee_id], t_before_consume) is True

    # agent-core records task
    t_before_task = datetime.now(timezone.utc) + timedelta(minutes=5)
    scope = json.dumps(["agent-core:trees", carol.wisp_tree_id], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    task_payload = json.dumps({"created_at": (t_before_task + timedelta(seconds=30)).isoformat()})
    async with isolated_mysql.transaction() as cur:
        await cur.execute(
            "INSERT INTO records (scope, `key`, version, value) VALUES (%s, %s, 1, %s)",
            (scope, b"task:fake-1", task_payload),
        )
    assert await event_svc.has_root_or_leaf_activity_since([carol.employee_id], t_before_task) is True


@pytest.mark.asyncio
async def test_relay_miner_frozen_snapshot_and_window_isolation(isolated_mysql: MySQLResource) -> None:
    """验证 cutoff_at 冻结隔离、硬链拉取与时间窗软认领/allowed_unclaimed_relay_ids 过滤。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=5)
    event_repo = EventRepository(isolated_mysql)

    a = await emp_repo.create(employee_id="m-a", display_name="A", auth_subject="s-ma", wisp_tree_id="t-ma")
    b = await emp_repo.create(employee_id="m-b", display_name="B", auth_subject="s-mb", wisp_tree_id="t-mb")
    c = await emp_repo.create(employee_id="m-c", display_name="C", auth_subject="s-mc", wisp_tree_id="t-mc")

    t0 = datetime(2026, 12, 27, 10, 0, 0, tzinfo=timezone.utc)
    r_claimed = await relay_repo.create_outbound(owner_employee_id=a.employee_id, to_employee_id=b.employee_id, intent="ask", summary="已认领")
    r_frozen_1 = await relay_repo.create_outbound(owner_employee_id=a.employee_id, to_employee_id=b.employee_id, intent="ask", summary="快照内-1")
    r_f1_rev = await relay_repo.request_owner_review(owner_employee_id=b.employee_id, relay_id=r_frozen_1.relay_id, expected_version=r_frozen_1.version)
    r_f1_ans = await relay_repo.resolve_after_owner_confirm(
        owner_employee_id=b.employee_id,
        relay_id=r_frozen_1.relay_id,
        expected_version=r_f1_rev.version,
        reply_summary="已收到，继续转交丙",
    )
    r_frozen_2 = await relay_repo.create_outbound(
        owner_employee_id=b.employee_id,
        to_employee_id=c.employee_id,
        intent="handoff",
        summary="快照内-2",
        parent_relay_id=r_f1_ans.relay_id,
        correlation_id=r_f1_ans.correlation_id,
    )
    r_f2_rev = await relay_repo.request_owner_review(owner_employee_id=c.employee_id, relay_id=r_frozen_2.relay_id, expected_version=r_frozen_2.version)
    r_f2_ans = await relay_repo.resolve_after_owner_confirm(
        owner_employee_id=c.employee_id,
        relay_id=r_frozen_2.relay_id,
        expected_version=r_f2_rev.version,
        reply_summary="丙已确认收到",
    )
    r_after_cutoff = await relay_repo.create_outbound(
        owner_employee_id=b.employee_id,
        to_employee_id=c.employee_id,
        intent="notify",
        summary="快照外新节点",
        no_reply_needed=True,
        parent_relay_id=r_f2_ans.relay_id,
        correlation_id=r_f1_ans.correlation_id,
    )

    async with isolated_mysql.transaction() as cur:
        for rid, ts in [
            (r_claimed.relay_id, t0),
            (r_frozen_1.relay_id, t0 + timedelta(minutes=1)),
            (r_frozen_2.relay_id, t0 + timedelta(minutes=2)),
            (r_after_cutoff.relay_id, t0 + timedelta(minutes=10)),
        ]:
            await cur.execute("UPDATE wisp_relays SET created_at = %s WHERE relay_id = %s", (to_mysql_utc_naive(ts), rid))

    ev = (
        await event_repo.create_event(
            title="已认领事件",
            summary="认领 r_claimed",
            items=[EventItemInput(relay_id=r_claimed.relay_id, role_in_event="root_seed", hop_order=0)],
        )
    ).event

    cutoff = t0 + timedelta(minutes=5)
    unclaimed = await relay_repo.list_unclaimed_for_miner(cutoff)
    assert [r.relay_id for r in unclaimed] == [r_frozen_1.relay_id, r_frozen_2.relay_id]

    chain = await relay_repo.list_by_correlation_for_miner(r_frozen_1.correlation_id, cutoff_at=cutoff)
    assert [r.relay_id for r in chain] == [r_frozen_1.relay_id, r_frozen_2.relay_id]

    win_all = await relay_repo.list_employee_window_for_miner(
        b.employee_id,
        t0 - timedelta(minutes=1),
        t0 + timedelta(minutes=30),
        cutoff_at=cutoff,
        allowed_unclaimed_relay_ids={r_frozen_1.relay_id},
    )
    assert [(item.relay.relay_id, item.direction, item.claimed_event_ids) for item in win_all] == [
        (r_claimed.relay_id, "inbound", (ev.event_id,)),
        (r_frozen_1.relay_id, "inbound", ()),
    ]

    win_claimed_only = await relay_repo.list_employee_window_for_miner(
        b.employee_id,
        t0 - timedelta(minutes=1),
        t0 + timedelta(minutes=30),
        cutoff_at=cutoff,
        allowed_unclaimed_relay_ids=set(),
    )
    assert [item.relay.relay_id for item in win_claimed_only] == [r_claimed.relay_id]


@pytest.mark.asyncio
async def test_multiturn_frozen_avatar_6_tools_4a_and_background_guidance_idempotency(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证多轮 FrozenAvatarSession 上下文保持、6 组工具含 4A 分段原件、零主树污染与后台直写小纸条幂等上限绕过。"""
    base = load_settings()
    settings = Settings(
        app=AppSettings(data_dir=tmp_path / "data", auth_secret_key="t019-secret-key-32-chars-minimum"),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=2, artifact_inspect_max_chars=256),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=2)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    work_note_svc = WorkNoteService(note_repo, artifact_service=artifact_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()

    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    manager.start()
    try:
        alice = await emp_repo.create(
            employee_id="emp-fa-a", display_name="分身甲", auth_subject="sub-fa-a", wisp_tree_id="tree-fa-a"
        )
        bob = await emp_repo.create(
            employee_id="emp-fa-b", display_name="分身乙", auth_subject="sub-fa-b", wisp_tree_id="tree-fa-b"
        )
        await work_note_svc.append_note(alice.employee_id, content="私密笔记_秘密口径42", category="fact", visibility="private")
        await work_note_svc.append_note(alice.employee_id, content="公开笔记_发布周四", category="process", visibility="shareable")
        r_closed = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="notify",
            summary="已归档通知_上线完成",
            no_reply_needed=True,
        )
        assert r_closed.status == "closed"
        long_text = "前段内容_" + ("A" * 160) + "|TAIL_MARKER_END"
        uploaded = await artifact_svc.upload_artifact(
            alice.employee_id,
            filename="detail.txt",
            content_bytes=long_text.encode("utf-8"),
            mime_type="text/plain",
        )
        event_id = new_uuid_v4()

        # 先在主树建立 1 个节点，记录基线节点数
        chat.enqueue(make_finish_completion("主树初始化完毕。"))
        t0 = await manager.submit_user_message(alice, message="基线主树消息")
        await t0.result()
        tree_before = await manager.get_tree_view(alice)
        assert tree_before is not None
        node_count_before = len(tree_before.nodes)

        # Turn 1：调用 5 个自定义工具（含 4A 分段原件）+ leave_guidance_note
        def _check_turn1_and_read_notes(_messages, tools, _idx):
            names = {t["function"]["name"] for t in (tools or [])}
            assert names == {
                "read_memory_overview",
                "recall_memory",
                "list_memories",
                "read_owner_work_notes",
                "inspect_owner_work_note",
                "read_owner_relays",
                "list_owner_artifacts",
                "inspect_owner_artifact",
                "list_active_guidance_notes",
                "leave_guidance_note",
                "finish_task",
            }
            return make_tool_call_completion("read_owner_work_notes", {"limit": 10})

        def _after_notes_read_relays(messages, _tools, _idx):
            joined = json.dumps(messages, ensure_ascii=False)
            assert "私密笔记_秘密口径42" in joined and "公开笔记_发布周四" in joined
            return make_tool_call_completion("read_owner_relays", {"status": "closed"})

        def _after_relays_list_art(messages, _tools, _idx):
            assert "已归档通知_上线完成" in json.dumps(messages, ensure_ascii=False)
            return make_tool_call_completion("list_owner_artifacts", {})

        def _after_list_inspect_art_p1(messages, _tools, _idx):
            assert "detail.txt" in json.dumps(messages, ensure_ascii=False)
            return make_tool_call_completion(
                "inspect_owner_artifact",
                {"artifact_id": uploaded.artifact.artifact_id, "offset": 0, "max_chars": 150},
            )

        def _after_p1_inspect_p2(messages, _tools, _idx):
            assert "offset=150" in json.dumps(messages, ensure_ascii=False)
            return make_tool_call_completion(
                "inspect_owner_artifact",
                {"artifact_id": uploaded.artifact.artifact_id, "offset": 150, "max_chars": 150},
            )

        def _after_p2_list_guidance(messages, _tools, _idx):
            assert "TAIL_MARKER_END" in json.dumps(messages, ensure_ascii=False)
            return make_tool_call_completion("list_active_guidance_notes", {})

        def _after_list_leave_guidance(_messages, _tools, _idx):
            return make_tool_call_completion(
                "leave_guidance_note",
                {
                    "topic": "确认发布复盘",
                    "guidance_text": "顺便问下周四发布复盘是否已完成。",
                    "idempotency_key": "avatar-note-1",
                },
            )

        def _verify_turn2_remembers_turn1(messages, _tools, _idx):
            joined = json.dumps(messages, ensure_ascii=False)
            assert "首轮调查问题_ALPHA" in joined
            assert "首轮汇总结论_BETA" in joined
            return make_finish_completion("二轮追问已完成_GAMMA")

        async with manager.open_frozen_avatar(alice, source_event_id=event_id) as avatar:
            chat.enqueue(
                _check_turn1_and_read_notes,
                _after_notes_read_relays,
                _after_relays_list_art,
                _after_list_inspect_art_p1,
                _after_p1_inspect_p2,
                _after_p2_list_guidance,
                _after_list_leave_guidance,
                make_finish_completion("首轮汇总结论_BETA"),
            )
            res1 = await avatar.ask("首轮调查问题_ALPHA")
            assert res1.answer == "首轮汇总结论_BETA"

            chat.enqueue(_verify_turn2_remembers_turn1)
            res2 = await avatar.ask("请继续确认刚才查到的要点")
            assert res2.answer == "二轮追问已完成_GAMMA"

        # 验证主树零新增节点
        tree_after = await manager.get_tree_view(alice)
        assert tree_after is not None and len(tree_after.nodes) == node_count_before

        # 验证冻结分身留下的小纸条已自动绑定 default source_event_id
        active_notes = await guide_svc.list_active(alice.employee_id)
        assert len(active_notes) == 1
        assert active_notes[0].source_event_id == event_id
        assert active_notes[0].idempotency_key == "avatar-note-1"

        # 后台直写小纸条工具工厂：写满 max_active=2 后，同 idempotency_key 重试仍幂等成功不报超限
        bg_reg = ToolRegistry(list(build_background_guidance_tools(guidance_service=guide_svc, guidance_max_active=2)))
        r_bg2 = await bg_reg.execute(
            "leave_employee_guidance_note",
            bg_reg.entries["leave_employee_guidance_note"].arguments_model(
                employee_id=alice.employee_id,
                topic="核对回滚演练",
                guidance_text="问问回滚演练结果。",
                source_event_id=event_id,
                idempotency_key="bg-note-2",
            ),
            hook_context=ToolHookContext(),
        )
        assert r_bg2.result.status == "succeeded"

        r_bg2_dup = await bg_reg.execute(
            "leave_employee_guidance_note",
            bg_reg.entries["leave_employee_guidance_note"].arguments_model(
                employee_id=alice.employee_id,
                topic="核对回滚演练-重试",
                guidance_text="重试不应报错。",
                source_event_id=event_id,
                idempotency_key="bg-note-2",
            ),
            hook_context=ToolHookContext(),
        )
        assert r_bg2_dup.result.status == "succeeded"
        assert r_bg2_dup.result.tool_result["guidance_id"] == r_bg2.result.tool_result["guidance_id"]

        r_bg3 = await bg_reg.execute(
            "leave_employee_guidance_note",
            bg_reg.entries["leave_employee_guidance_note"].arguments_model(
                employee_id=alice.employee_id,
                topic="超限新条",
                guidance_text="应该被 max_active=2 拒绝。",
                idempotency_key="bg-note-3",
            ),
            hook_context=ToolHookContext(),
        )
        assert r_bg3.result.status == "failed"

        r_list = await bg_reg.execute(
            "list_employee_guidance_notes",
            bg_reg.entries["list_employee_guidance_notes"].arguments_model(employee_id=alice.employee_id),
            hook_context=ToolHookContext(),
        )
        assert r_list.result.status == "succeeded"
        assert r_list.result.tool_result["active_count"] == 2
        assert r_list.result.tool_result["max_active"] == 2
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_option_a_guidance_slot_injection_and_ack_closure(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证 Guidance Box 原生 RequestGuidance：[纸条-N] 零 UUID 泄露、update_guidance_note 回写为 done、未提保持 pending、重复/失效/版本冲突幂等。"""
    base = load_settings()
    settings = Settings(
        app=AppSettings(data_dir=tmp_path / "data", auth_secret_key="t019-ack-secret-32-chars-minimum"),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    work_note_svc = WorkNoteService(note_repo, artifact_service=artifact_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()

    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    manager.start()
    try:
        alice = await emp_repo.create(
            employee_id="emp-ack-a", display_name="AckAlice", auth_subject="sub-ack-a", wisp_tree_id="tree-ack-a"
        )
        evt_id = new_uuid_v4()
        g1 = await guide_svc.leave_note(
            alice.employee_id,
            topic="核对发票",
            guidance_text="顺便问下供应商发票是否已收到。",
            source_event_id=evt_id,
        )
        g2 = await guide_svc.leave_note(
            alice.employee_id,
            topic="确认周报",
            guidance_text="合适时问下周报进展。",
            source_event_id=evt_id,
        )

        # 验证 dynamic_context_provider 已彻底剥离 [提示-N]，改由原生 RequestGuidance 注入 <system-guidence>
        snapshot = await manager.build_dynamic_context_snapshot(alice.employee_id)
        assert "[提示-" not in snapshot
        assert "[纸条-" not in snapshot
        assert g1.guidance_id not in snapshot
        assert g2.guidance_id not in snapshot
        assert evt_id not in snapshot

        # 本轮通过原生 <system-guidence> 注入 [纸条-1] / [纸条-2]；仅对 [纸条-1] 调 update_guidance_note，再测重复与不存在槽位 99
        def _step1_update_1(messages, tools, _idx):
            joined = json.dumps(messages, ensure_ascii=False)
            assert "<system-guidence>" in joined
            assert "[纸条-1]" in joined and g1.guidance_id not in joined and evt_id not in joined
            assert "update_guidance_note" in {t["function"]["name"] for t in (tools or [])}
            assert "ack_guidance_asked" not in {t["function"]["name"] for t in (tools or [])}
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 1, "status": "done", "note": "主人已确认发票收到"}
            )

        def _step2_update_1_repeat(_messages, _tools, _idx):
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 1, "status": "done", "note": "重复回写"}
            )

        def _step3_update_99(messages, _tools, _idx):
            assert g1.guidance_id not in json.dumps(messages, ensure_ascii=False)
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 99, "status": "done", "note": "无效槽位"}
            )

        chat.enqueue(
            _step1_update_1,
            _step2_update_1_repeat,
            _step3_update_99,
            make_finish_completion("顺便问一句，供应商发票收到了吗？"),
        )
        task = await manager.submit_user_message(alice, message="今天天气不错")
        await task.result()

        # 验证 g1 变为 done (consumed_at 非空)，g2 保持 pending（首轮注入 remind_count=1）
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT guidance_id, status, version, consumed_at, remind_count FROM wisp_guidance_notes WHERE employee_id = %s",
                    (alice.employee_id,),
                )
                rows = {row[0]: row for row in await cur.fetchall()}
        assert rows[g1.guidance_id][1] == "done"
        assert int(rows[g1.guidance_id][2]) == 3  # insert v1 -> claim v2 -> update done v3
        assert rows[g1.guidance_id][3] is not None
        assert int(rows[g1.guidance_id][4]) == 1
        assert rows[g2.guidance_id][1] == "pending"
        assert int(rows[g2.guidance_id][2]) == 2  # insert v1 -> claim v2
        assert int(rows[g2.guidance_id][4]) == 1

        # 外部先行结束 g2 后，模拟旧任务持有的快照槽位调用 update_guidance_note(slot=2) -> 幂等返回温和提示不抛错、不泄露 UUID
        await guide_svc.mark_dismissed(alice.employee_id, guidance_id=g2.guidance_id, expected_version=int(rows[g2.guidance_id][2]))
        from app.agent.wisp.tool import build_update_guidance_note_tool

        stale_snapshot = {2: (g2.guidance_id, int(rows[g2.guidance_id][2]))}
        upd_reg = ToolRegistry(
            [
                build_update_guidance_note_tool(
                    alice.employee_id,
                    snapshot_getter=lambda: stale_snapshot,
                    guidance_service=guide_svc,
                )
            ]
        )
        conflict_res = await upd_reg.execute(
            "update_guidance_note",
            upd_reg.entries["update_guidance_note"].arguments_model(slot=2, status="done", note="尝试重复"),
            hook_context=ToolHookContext(),
        )
        assert conflict_res.result.status == "succeeded"
        assert conflict_res.result.tool_result["updated"] is False
        assert g2.guidance_id not in (conflict_res.result.content.text or "")
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_rework_finding1_snapshot_isolation_ttl_expiry_and_uuid_redaction(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """回归 #1：并发刷新与跨轮旧槽位不误核销 B、快照后 TTL 过期原子拒核销、topic/正文 UUID 全遮盖。"""
    base = load_settings()
    settings = Settings(
        app=AppSettings(data_dir=tmp_path / "data", auth_secret_key="t019-rw1-f1-secret-32-chars-min"),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    work_note_svc = WorkNoteService(note_repo, artifact_service=artifact_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()

    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    manager.start()
    try:
        emp = await emp_repo.create(
            employee_id="emp-rw1-f1", display_name="回归甲", auth_subject="sub-rw1-f1", wisp_tree_id="tree-rw1-f1"
        )
        evt_uuid = new_uuid_v4()
        random_uuid = new_uuid_v4()
        note_a = await guide_svc.leave_note(
            emp.employee_id,
            topic=f"提示甲{evt_uuid}核对",
            guidance_text=f"请确认事件{evt_uuid}及编号{random_uuid}。",
            source_event_id=evt_uuid,
        )
        note_b = await guide_svc.leave_note(
            emp.employee_id,
            topic="提示乙保留",
            guidance_text="不要误核销我。",
        )

        # 1. dynamic_context_provider 零 [提示-N]；首轮 <system-guidence> 遮盖紧贴中文的 UUID / source_event_id / random UUID
        snap1 = await manager.build_dynamic_context_snapshot(emp.employee_id)
        assert "[提示-" not in snap1 and "[纸条-" not in snap1

        def _t1_check_and_noop(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if "<system-guidence>" in str(m.get("content") or "") and "[纸条-1]" in str(m.get("content") or "")
            ]
            assert g_msgs, "未找到首轮 <system-guidence> 纸条注入消息"
            msg = g_msgs[-1]
            assert "[纸条-1]" in msg and "[纸条-2]" in msg
            assert note_a.guidance_id not in msg
            assert note_b.guidance_id not in msg
            assert evt_uuid not in msg
            assert random_uuid not in msg
            assert "[已脱敏编号]" in msg
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 999, "status": "done", "note": "无效槽位"}
            )

        chat.enqueue(
            _t1_check_and_noop,
            make_finish_completion("首轮结束，未回写任何提示。"),
        )
        t1 = await manager.submit_user_message(emp, message="第一轮")
        await t1.result()

        # 外部撤回 A（读最新 version），并将 B 的 next_remind_at 拉回过去以立即触发第二轮注入
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT guidance_id, version FROM wisp_guidance_notes WHERE employee_id = %s",
                    (emp.employee_id,),
                )
                vers = {r[0]: int(r[1]) for r in await cur.fetchall()}
        await guide_svc.mark_dismissed(emp.employee_id, guidance_id=note_a.guidance_id, expected_version=vers[note_a.guidance_id])
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_guidance_notes SET next_remind_at = UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE WHERE guidance_id = %s",
                (note_b.guidance_id,),
            )

        # Turn 2：<system-guidence> 仅含 [纸条-2]；模型尝试用旧编号 slot=1 -> 拒绝(correctable + invalid_action)，B 仍保持 pending；再用 slot=2 -> done
        def _t2_update_stale(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if "<system-guidence>" in str(m.get("content") or "") and "内部背景提示" in str(m.get("content") or "")
            ]
            assert g_msgs, "未找到第二轮 <system-guidence> 纸条注入消息"
            assert "[纸条-1]" not in g_msgs[-1]
            assert "[纸条-2]" in g_msgs[-1]
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 1, "status": "done", "note": "误用旧槽位"}
            )

        def _t2_update_stale_check(messages, _tools, _idx):
            assert "不在本轮可回写列表中" in json.dumps(messages, ensure_ascii=False)
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 2, "status": "done", "note": "已确认完毕"}
            )

        chat.enqueue(
            _t2_update_stale,
            _t2_update_stale_check,
            make_finish_completion("第二轮结束。"),
        )
        t2 = await manager.submit_user_message(emp, message="第二轮")
        await t2.result()

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT guidance_id, status, version, consumed_at FROM wisp_guidance_notes WHERE employee_id = %s",
                    (emp.employee_id,),
                )
                rows = {r[0]: r for r in await cur.fetchall()}
        assert rows[note_a.guidance_id][1] == "failed"
        assert rows[note_b.guidance_id][1] == "done"
        assert int(rows[note_b.guidance_id][2]) == 4  # insert v1 -> t1 claim v2 -> t2 claim v3 -> done v4
        assert rows[note_b.guidance_id][3] is not None

        # 3. 并发快照隔离验证：直接绑定旧快照 {1: (note_a), 2: (note_c)}，外部撤回 A、过期 C，
        #    验证 slot=1 不误耗 C，且 slot=2 因 C 已过期原子拒核销（status 保持 pending、consumed_at NULL）。
        note_c = await guide_svc.leave_note(
            emp.employee_id,
            topic="即将过期提示",
            guidance_text="稍后 TTL 到期。",
            expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
        )
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_guidance_notes SET expires_at = UTC_TIMESTAMP(6) - INTERVAL 2 SECOND WHERE guidance_id = %s",
                (note_c.guidance_id,),
            )
        from app.agent.wisp.tool import build_update_guidance_note_tool

        bound_slots = {1: (note_a.guidance_id, note_a.version), 2: (note_c.guidance_id, note_c.version)}
        upd_reg = ToolRegistry(
            [
                build_update_guidance_note_tool(
                    emp.employee_id,
                    snapshot_getter=lambda: bound_slots,
                    guidance_service=guide_svc,
                )
            ]
        )
        r_stale_a = await upd_reg.execute(
            "update_guidance_note",
            upd_reg.entries["update_guidance_note"].arguments_model(slot=1, status="done", note="旧槽位"),
            hook_context=ToolHookContext(),
        )
        assert r_stale_a.result.tool_result["updated"] is False
        r_exp_c = await upd_reg.execute(
            "update_guidance_note",
            upd_reg.entries["update_guidance_note"].arguments_model(slot=2, status="done", note="过期核销"),
            hook_context=ToolHookContext(),
        )
        assert r_exp_c.result.tool_result["updated"] is False
        assert r_exp_c.result.tool_result["reason"] == "expired_or_unavailable"
        assert note_c.guidance_id not in (r_exp_c.result.content.text or "")

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT status, version, consumed_at FROM wisp_guidance_notes WHERE guidance_id = %s",
                    (note_c.guidance_id,),
                )
                c_row = await cur.fetchone()
        assert c_row == ("pending", 1, None)

        # 4. 顺带验证正文中含 guidance_id 自身（直接写入 DB 模拟）也会在原生 RequestGuidance 渲染时被遮盖
        note_d = await guide_svc.leave_note(
            emp.employee_id,
            topic="正文含自身ID",
            guidance_text="占位",
        )
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_guidance_notes SET guidance_text = %s WHERE guidance_id = %s",
                (f"自身编号{note_d.guidance_id}结尾", note_d.guidance_id),
            )
        chat.enqueue(
            lambda msgs, _tools, _i: (
                (_ for _ in ()).throw(AssertionError("leaked guidance_id"))
                if note_d.guidance_id in json.dumps(msgs, ensure_ascii=False)
                else make_finish_completion("脱敏完成。")
            )
        )
        t_d = await manager.submit_user_message(emp, message="检查脱敏")
        await t_d.result()
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_rework_finding2_leave_note_1062_rr_fallback_and_true_active_count(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """回归 #2：RR 预查后独立连接抢先提交引发 1062 时回滚新连接复用；PRIMARY 冲突不误复用；list_* active_count 反映总数。"""
    from contextlib import asynccontextmanager

    from asyncmy.errors import IntegrityError

    from app.agent.wisp.tool import build_frozen_avatar_custom_tools

    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    emp = await emp_repo.create(
        employee_id="emp-rw1-f2", display_name="回归乙", auth_subject="sub-rw1-f2", wisp_tree_id="tree-rw1-f2"
    )

    # 1. 复现 RR 1062：在预查之后、INSERT INTO wisp_guidance_notes 之前由独立连接提交同 employee_id + idempotency_key
    winner_id = new_uuid_v4()
    injected = {"done": False}

    class _RaceDBProxy:
        def __init__(self, real: MySQLResource) -> None:
            self._real = real

        def connection(self):
            return self._real.connection()

        @asynccontextmanager
        async def transaction(self):
            async with self._real.transaction() as real_cur:
                class _CurProxy:
                    @property
                    def rowcount(self) -> int:
                        return real_cur.rowcount

                    async def execute(self_cur, query: str, args=None):
                        if (
                            not injected["done"]
                            and query.startswith("INSERT INTO wisp_guidance_notes")
                            and args is not None
                        ):
                            injected["done"] = True
                            # 独立连接抢先提交同 (employee_id, idempotency_key)，处于外层 RR 快照之外
                            async with self._real.transaction() as win_cur:
                                await win_cur.execute(
                                    "INSERT INTO wisp_guidance_notes "
                                    "(guidance_id, employee_id, topic, guidance_text, source_summary, "
                                    "source_event_id, idempotency_key, status, expires_at, consumed_at, "
                                    "version, created_at, updated_at) "
                                    "VALUES (%s, %s, 'winner', 'win-text', NULL, NULL, %s, 'pending', NULL, NULL, "
                                    "1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                                    (winner_id, emp.employee_id, "race-idem-1"),
                                )
                        return await real_cur.execute(query, args)

                    async def fetchone(self_cur):
                        return await real_cur.fetchone()

                    async def fetchall(self_cur):
                        return await real_cur.fetchall()

                yield _CurProxy()

    race_repo = GuidanceNoteRepository(_RaceDBProxy(isolated_mysql), max_active=5)  # type: ignore[arg-type]
    reused = await race_repo.leave_note(
        owner_employee_id=emp.employee_id,
        topic="loser",
        guidance_text="lose-text",
        idempotency_key="race-idem-1",
    )
    assert injected["done"] is True
    assert reused.guidance_id == winner_id
    assert reused.topic == "winner"

    # 2. 相同 PRIMARY guidance_id 但不同 idempotency_key 必须继续抛 IntegrityError，不得误复用
    with pytest.raises(IntegrityError):
        await guide_repo.leave_note(
            owner_employee_id=emp.employee_id,
            topic="dup-pk",
            guidance_text="should-fail",
            idempotency_key="other-key-2",
            guidance_id=winner_id,
        )

    # 3. 真实 active_count 不被 limit 截断（含 2 条 active + 1 条 dismissed + 1 条 expired）
    await guide_repo.leave_note(owner_employee_id=emp.employee_id, topic="有效2", guidance_text="active-2")
    n_dis = await guide_repo.leave_note(owner_employee_id=emp.employee_id, topic="撤回", guidance_text="dis")
    await guide_repo.mark_dismissed(
        owner_employee_id=emp.employee_id, guidance_id=n_dis.guidance_id, expected_version=n_dis.version
    )
    await guide_repo.leave_note(
        owner_employee_id=emp.employee_id,
        topic="已过期",
        guidance_text="exp",
        expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
    )

    guide_svc = GuidanceNoteService(guide_repo)
    art_svc = ArtifactService(art_repo, data_dir=tmp_path, policy=WispPolicySettings())
    note_svc = WorkNoteService(note_repo, artifact_service=art_svc)
    frozen_reg = ToolRegistry(
        list(
            build_frozen_avatar_custom_tools(
                owner_employee_id=emp.employee_id,
                work_note_service=note_svc,
                relay_repo=relay_repo,
                employee_repo=emp_repo,
                artifact_service=art_svc,
                guidance_service=guide_svc,
                guidance_max_active=5,
            )
        )
    )
    r_fa = await frozen_reg.execute(
        "list_active_guidance_notes",
        frozen_reg.entries["list_active_guidance_notes"].arguments_model(limit=1),
        hook_context=ToolHookContext(),
    )
    assert r_fa.result.tool_result["active_count"] == 2
    assert r_fa.result.tool_result["returned_count"] == 1
    assert len(r_fa.result.tool_result["notes"]) == 1
    assert "有效 2 / 上限 5，本次展示 1 条" in (r_fa.result.content.text or "")

    bg_reg = ToolRegistry(list(build_background_guidance_tools(guidance_service=guide_svc, guidance_max_active=5)))
    r_bg = await bg_reg.execute(
        "list_employee_guidance_notes",
        bg_reg.entries["list_employee_guidance_notes"].arguments_model(employee_id=emp.employee_id, limit=1),
        hook_context=ToolHookContext(),
    )
    assert r_bg.result.tool_result["active_count"] == 2
    assert r_bg.result.tool_result["returned_count"] == 1
    assert len(r_bg.result.tool_result["notes"]) == 1
    assert "有效 2 / 上限 5，本次展示 1 条" in (r_bg.result.content.text or "")


@pytest.mark.asyncio
async def test_rework_finding3_append_event_pure_replay_and_stale_version(
    isolated_mysql: MySQLResource,
) -> None:
    """回归 #3：awaiting_closure 纯重放已认领 relay 不回切 open、不递增 version；stale version 仍报冲突；新 relay 正常回切。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=5)
    event_svc = EventService(EventRepository(isolated_mysql))

    a = await emp_repo.create(employee_id="emp-rw3-a", display_name="甲", auth_subject="s-rw3-a", wisp_tree_id="t-rw3-a")
    b = await emp_repo.create(employee_id="emp-rw3-b", display_name="乙", auth_subject="s-rw3-b", wisp_tree_id="t-rw3-b")
    c = await emp_repo.create(employee_id="emp-rw3-c", display_name="丙", auth_subject="s-rw3-c", wisp_tree_id="t-rw3-c")

    r1 = await relay_repo.create_outbound(owner_employee_id=a.employee_id, to_employee_id=b.employee_id, intent="ask", summary="首条")
    r2 = await relay_repo.create_outbound(owner_employee_id=b.employee_id, to_employee_id=c.employee_id, intent="ask", summary="新条")

    ev = (
        await event_svc.create_event(
            title="核实重放事件",
            summary="初始",
            items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
        )
    ).event
    ev_wait = await event_svc.record_closure_check(
        ev.event_id,
        expected_version=ev.version,
        next_status="awaiting_closure",
        closure_check={"conclusions": {"b": "待回音"}},
    )
    assert ev_wait.status == "awaiting_closure"

    # stale expected_version 必须拒绝
    with pytest.raises(BusinessConflictError):
        await event_svc.append_event(
            ev_wait.event_id,
            expected_version=ev_wait.version - 1,
            items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
        )

    # 纯重放已认领 relay：不变状态、不递增版本、不刷新 updated_at
    replay = await event_svc.append_event(
        ev_wait.event_id,
        expected_version=ev_wait.version,
        items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
    )
    assert replay.deduplicated is True
    assert replay.reopened is False
    assert replay.event.status == "awaiting_closure"
    assert replay.event.version == ev_wait.version
    assert replay.event.updated_at == ev_wait.updated_at

    # 真正新增 relay：自动回切 open 并递增 version
    extended = await event_svc.append_event(
        ev_wait.event_id,
        expected_version=ev_wait.version,
        items=[EventItemInput(relay_id=r2.relay_id, role_in_event="leaf", hop_order=1)],
    )
    assert extended.deduplicated is False
    assert extended.reopened is True
    assert extended.event.status == "open"
    assert extended.event.version == ev_wait.version + 1


@pytest.mark.asyncio
async def test_rework_finding4_stage2_findings_structural_guard(
    isolated_mysql: MySQLResource,
) -> None:
    """回归 #4：create_event 与 update_stage2_result 均拒绝 content_chunk/未授权键/非法 UUID，允许白名单 5 键合法结构。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=5)
    event_svc = EventService(EventRepository(isolated_mysql))

    a = await emp_repo.create(employee_id="emp-rw4-a", display_name="甲", auth_subject="s-rw4-a", wisp_tree_id="t-rw4-a")
    b = await emp_repo.create(employee_id="emp-rw4-b", display_name="乙", auth_subject="s-rw4-b", wisp_tree_id="t-rw4-b")
    r1 = await relay_repo.create_outbound(owner_employee_id=a.employee_id, to_employee_id=b.employee_id, intent="ask", summary="核查证据")

    art_id = new_uuid_v4()
    note_id = new_uuid_v4()
    guide_id = new_uuid_v4()

    bad_payloads = [
        {"evidence_refs": [{"artifact_id": art_id, "content_chunk": "SYNTHETIC_RAW_TEXT"}]},
        {"raw_body": "SYNTHETIC_RAW_TEXT"},
        {"evidence_refs": [{"kind": "relay", "ref_id": r1.relay_id}]},
        {"evidence_refs": [{"relay_id": r1.relay_id}]},
        {"evidence_refs": [{"kind": "artifact", "ref_id": art_id}]},
        {"evidence_refs": [{"ref_id": art_id}]},
        {"evidence_refs": [{"work_note_id": note_id, "artifact_id": art_id}]},
        {"evidence_refs": [{"kind": "artifact", "note": "缺少 ref_id"}]},
        {"evidence_refs": [{"artifact_id": "not-a-uuid"}]},
        {"followup_guidance_ids": ["not-a-uuid"]},
    ]
    for bad in bad_payloads:
        with pytest.raises(InvalidInputError) as exc_info:
            await event_svc.create_event(
                title="非法证据",
                summary="应被拒绝",
                items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
                stage2_findings=bad,
            )
        assert "SYNTHETIC_RAW_TEXT" not in str(exc_info.value)

    valid_findings = {
        "participants": [{"employee_id": a.employee_id, "role": "发起人", "info_delta": "提出排期确认"}],
        "bottlenecks": ["等待乙确认窗口", {"summary": "依赖上游配置", "employee_id": b.employee_id, "category": "dep"}],
        "evidence_refs": [
            {"artifact_id": art_id, "note": "已定位发版单"},
            {"work_note_id": note_id, "summary": "口径一致"},
        ],
        "open_questions": ["具体冻结小时节点？"],
        "followup_guidance_ids": [guide_id],
    }
    ev = (
        await event_svc.create_event(
            title="合法结构事件",
            summary="允许白名单 5 键",
            items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
            stage2_status="completed",
            stage2_findings=valid_findings,
        )
    ).event
    assert ev.stage2_findings == valid_findings

    for bad in bad_payloads:
        with pytest.raises(InvalidInputError) as exc_info:
            await event_svc.update_stage2_result(
                ev.event_id,
                expected_version=ev.version,
                stage2_status="completed",
                stage2_findings=bad,
            )
        assert "SYNTHETIC_RAW_TEXT" not in str(exc_info.value)

    updated = await event_svc.update_stage2_result(
        ev.event_id,
        expected_version=ev.version,
        stage2_status="needs_followup",
        stage2_findings=valid_findings,
    )
    assert updated.stage2_status == "needs_followup"
    assert updated.stage2_findings == valid_findings


@pytest.mark.asyncio
async def test_rework2_closure_guard_and_slot_pruning(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """回归 REWORK #2：done 事件禁止重复核实或倒退；失效小纸条映射自动清理且单调编号不重用、无硬上限。"""

    # 1. done 归档与水位追平后，重复 done / open / awaiting_closure 全部拒绝且不改归档数据
    emp_repo = EmployeeRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=5)
    event_svc = EventService(EventRepository(isolated_mysql))
    a = await emp_repo.create(employee_id="emp-r2-a", display_name="甲", auth_subject="s-r2-a", wisp_tree_id="t-r2-a")
    b = await emp_repo.create(employee_id="emp-r2-b", display_name="乙", auth_subject="s-r2-b", wisp_tree_id="t-r2-b")
    r1 = await relay_repo.create_outbound(owner_employee_id=a.employee_id, to_employee_id=b.employee_id, intent="ask", summary="核实结案守卫")
    ev = (
        await event_svc.create_event(
            title="结案守卫测试",
            summary="初始",
            items=[EventItemInput(relay_id=r1.relay_id, role_in_event="root_seed", hop_order=0)],
        )
    ).event
    done_ev = await event_svc.record_closure_check(
        ev.event_id,
        expected_version=ev.version,
        next_status="done",
        closure_check={"conclusions": {"a": "已完成"}},
    )
    assert done_ev.status == "done" and done_ev.closed_at is not None
    async with isolated_mysql.transaction() as cur:
        await cur.execute(
            "UPDATE wisp_events SET ontology_synced_version = %s WHERE event_id = %s",
            (done_ev.version, done_ev.event_id),
        )
    assert await event_svc.list_events_pending_ontology_sync() == []

    for next_status in ("done", "open", "awaiting_closure"):
        with pytest.raises(BusinessConflictError):
            await event_svc.record_closure_check(
                done_ev.event_id,
                expected_version=done_ev.version,
                next_status=next_status,  # type: ignore[arg-type]
                closure_check={"conclusions": {"a": "试图篡改"}},
            )

    reloaded = await event_svc.get_event(done_ev.event_id)
    assert reloaded is not None
    assert reloaded.status == "done"
    assert reloaded.closed_at == done_ev.closed_at
    assert reloaded.version == done_ev.version
    assert reloaded.ontology_synced_version == done_ev.version
    assert await event_svc.list_events_pending_ontology_sync() == []

    # 2. _guidance_slot_ids 映射随终态自动清理，清空时移除员工键；单调编号允许空号且永不重用；slot 无人工硬上限
    from app.agent.wisp.tool.guidance import UpdateGuidanceNoteArguments

    assert UpdateGuidanceNoteArguments(slot=1_500_000, status="done", note="ok").slot == 1_500_000

    base = load_settings()
    settings = Settings(
        app=AppSettings(data_dir=tmp_path / "data", auth_secret_key="t019-rw2-secret-32-chars-minimum"),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    work_note_svc = WorkNoteService(note_repo, artifact_service=artifact_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    manager.start()
    try:
        n1 = await guide_svc.leave_note(a.employee_id, topic="T1", guidance_text="G1")
        n2 = await guide_svc.leave_note(a.employee_id, topic="T2", guidance_text="G2")
        s1 = manager._slot_for_guidance(a.employee_id, n1.guidance_id)
        s2 = manager._slot_for_guidance(a.employee_id, n2.guidance_id)
        assert (s1, s2) == (1, 2)
        assert set(manager._guidance_slot_ids[a.employee_id].keys()) == {n1.guidance_id, n2.guidance_id}

        manager._drop_guidance_slot_mapping(a.employee_id, n1.guidance_id)
        assert set(manager._guidance_slot_ids[a.employee_id].keys()) == {n2.guidance_id}

        manager._drop_guidance_slot_mapping(a.employee_id, n2.guidance_id)
        assert a.employee_id not in manager._guidance_slot_ids

        n3 = await guide_svc.leave_note(a.employee_id, topic="T3", guidance_text="G3")
        s3 = manager._slot_for_guidance(a.employee_id, n3.guidance_id)
        assert s3 == 3
        assert manager._guidance_slot_ids[a.employee_id] == {n3.guidance_id: 3}
    finally:
        await manager.close()
