"""T-036 综合回归：Guidance Box 5 状态机/迁移 007/Top-K 限流/巡检/CLI、原生 RequestGuidance 与全量 system_guidance/retry_guidance。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import asyncmy
import pytest
from agent_core import ToolRegistry, schema_sql
from agent_core.core.tool.hooks import ToolHookContext
from pydantic import ValidationError

from app.agent.employee_finder import (
    EmployeeFinderRunner,
    MySQLEmployeeSearchBackend,
    build_foreground_colleague_search_tools,
)
from app.agent.relay_miner.contracts import RelayMinerRunOptions
from app.agent.relay_miner.prompts import (
    CLOSURE_VERIFIER_ROLE_PROMPT,
    STAGE2_INVESTIGATOR_ROLE_PROMPT,
)
from app.agent.relay_miner.tool import (
    ClosureVerdict,
    FrozenAvatarPool,
    Stage2Submission,
    TraceDecision,
    build_closure_verifier_tools,
    build_global_miner_tools,
    build_relay_tracer_tools,
    build_stage2_investigator_tools,
)
from app.agent.wisp import WispAgentManager
from app.agent.wisp.prompts import FROZEN_AVATAR_ROLE_PROMPT, WISP_ROLE_PROMPT
from app.agent.wisp.tool import (
    build_background_guidance_tools,
    build_foreground_wisp_tools,
    build_frozen_avatar_custom_tools,
    build_leave_guidance_note_tool,
    build_restricted_relay_eval_tools,
    build_update_guidance_note_tool,
    redact_guidance_display_text,
)
from app.cli import _build_relay_miner_stack
from app.config import PROJECT_ROOT, Settings, load_raw_env
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings, load_wisp_policy_settings
from app.infrastructure.mysql import MySQLResource
from app.model import ConflictError, PolicyViolationError, new_uuid_v4, to_mysql_utc_naive
from app.model.text_guard import SealedTextGuard
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.event import EventRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.errors import BusinessConflictError, InvalidInputError, ServiceUnavailableError
from app.service.event import EventService
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.tool.common import (
    build_tool_guidance,
    error_execution,
    redact_internal_ids,
    validate_tool_schemas,
)
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)


def _split_sql(raw: str) -> list[str]:
    lines = [ln for ln in raw.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def _make_settings(
    mysql: MySQLResource,
    tmp_path: Path,
    *,
    guidance_max_active: int = 5,
    guidance_inject_max_per_turn: int = 2,
    guidance_default_remind_interval_hours: int = 12,
    guidance_default_max_reminders: int = 3,
) -> Settings:
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix="/artisan-engine/wisp/api",
            auth_secret_key="t036-guidance-box-secret-key-32-chars",
        ),
        mysql=mysql.settings,
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(
            max_hops=3,
            guidance_max_active=guidance_max_active,
            guidance_inject_max_per_turn=guidance_inject_max_per_turn,
            guidance_default_remind_interval_hours=guidance_default_remind_interval_hours,
            guidance_default_max_reminders=guidance_default_max_reminders,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )


def _make_stack(mysql: MySQLResource, tmp_path: Path, **policy_kwargs: Any) -> dict[str, Any]:
    settings = _make_settings(mysql, tmp_path, **policy_kwargs)
    emp_repo = EmployeeRepository(mysql)
    art_repo = ArtifactRepository(mysql)
    note_repo = WorkNoteRepository(mysql)
    relay_repo = RelayRepository(mysql, max_hops=settings.wisp.max_hops)
    event_repo = EventRepository(mysql)
    guide_repo = GuidanceNoteRepository(
        mysql,
        max_active=settings.wisp.guidance_max_active,
        default_remind_interval_hours=settings.wisp.guidance_default_remind_interval_hours,
        default_max_reminders=settings.wisp.guidance_default_max_reminders,
    )
    art_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    note_svc = WorkNoteService(note_repo, artifact_service=art_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=art_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    event_svc = EventService(event_repo, artifact_service=art_svc)
    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()
    manager = WispAgentManager(
        settings=settings,
        mysql=mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=note_svc,
        artifact_service=art_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    manager.start()
    return {
        "settings": settings,
        "emp_repo": emp_repo,
        "art_repo": art_repo,
        "note_repo": note_repo,
        "relay_repo": relay_repo,
        "event_repo": event_repo,
        "guide_repo": guide_repo,
        "art_svc": art_svc,
        "note_svc": note_svc,
        "relay_svc": relay_svc,
        "guide_svc": guide_svc,
        "event_svc": event_svc,
        "chat": chat,
        "hm": hm,
        "manager": manager,
    }


@pytest.mark.asyncio
async def test_migration_007_idempotent_with_legacy_row_backfill() -> None:
    """从 006 基线（含旧态 active/consumed/dismissed 行）连跑 007 两次：幂等退出、状态映射与默认回填。"""
    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password

    init_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "init"
    sql_001 = (init_dir / "001-agent-core-schema.sql").read_text(encoding="utf-8")
    sql_002 = (init_dir / "002-wisp-schema.sql").read_text(encoding="utf-8")
    pre_007_sql_002 = (
        sql_002.replace(
            "    status VARCHAR(32) NOT NULL DEFAULT 'pending',\n",
            "    status VARCHAR(32) NOT NULL DEFAULT 'active',\n",
            1,
        )
        .replace(
            "    producer_agent VARCHAR(64) NOT NULL DEFAULT 'frozen_avatar',\n"
            "    priority TINYINT NOT NULL DEFAULT 50,\n"
            "    dedup_key VARCHAR(128) COLLATE utf8mb4_bin NULL,\n"
            "    remind_interval_hours INT NOT NULL DEFAULT 12,\n"
            "    max_reminders INT NOT NULL DEFAULT 3,\n"
            "    remind_count INT NOT NULL DEFAULT 0,\n"
            "    next_remind_at DATETIME(6) NULL,\n"
            "    last_reminded_at DATETIME(6) NULL,\n"
            "    last_wisp_updated_at DATETIME(6) NULL,\n"
            "    progress_notes_json JSON NULL,\n"
            "    resolution_summary TEXT NULL,\n",
            "",
            1,
        )
        .replace(
            "    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key),\n"
            "    KEY idx_wisp_guidance_box_inject (employee_id, status, next_remind_at, priority, created_at),\n"
            "    KEY idx_wisp_guidance_patrol (status, expires_at, next_remind_at),\n"
            "    KEY idx_wisp_guidance_dedup (employee_id, dedup_key, status)\n",
            "    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key)\n",
            1,
        )
    )
    assert "producer_agent" not in pre_007_sql_002
    mig_007 = _split_sql(
        (PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations" / "007-guidance-box.sql").read_text(
            encoding="utf-8"
        )
    )
    temp_db = f"wisp_test_m007_{uuid.uuid4().hex[:8]}"
    conn = await asyncmy.connect(
        host=host, port=port, user="root", password=root_password, connect_timeout=5, autocommit=True
    )
    db_created = False
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"CREATE DATABASE `{temp_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
            db_created = True
            await cur.execute(f"USE `{temp_db}`")
            for stmt in _split_sql(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql(pre_007_sql_002):
                await cur.execute(stmt)

            g_act, g_con, g_dis = new_uuid_v4(), new_uuid_v4(), new_uuid_v4()
            t_seed = datetime(2026, 12, 20, 8, 0, 0)
            await cur.execute(
                "INSERT INTO wisp_guidance_notes "
                "(guidance_id, employee_id, topic, guidance_text, status, expires_at, consumed_at, version, created_at, updated_at) "
                "VALUES "
                "(%s, 'emp-1', 'T-act', 'body1', 'active', NULL, NULL, 1, %s, %s),"
                "(%s, 'emp-1', 'T-con', 'body2', 'consumed', NULL, %s, 2, %s, %s),"
                "(%s, 'emp-1', 'T-dis', 'body3', 'dismissed', NULL, NULL, 2, %s, %s)",
                (g_act, t_seed, t_seed, g_con, t_seed, t_seed, t_seed, g_dis, t_seed, t_seed),
            )

            for _ in range(2):
                for stmt in mig_007:
                    await cur.execute(stmt)

            await cur.execute(
                "SELECT guidance_id, status, next_remind_at, progress_notes_json FROM wisp_guidance_notes"
            )
            rows = {r[0]: r for r in await cur.fetchall()}
            assert rows[g_act][1] == "pending"
            assert rows[g_act][2] == t_seed
            assert json.loads(rows[g_act][3]) == []
            assert rows[g_con][1] == "done"
            assert rows[g_con][2] is None
            assert json.loads(rows[g_con][3]) == []
            assert rows[g_dis][1] == "failed"
            assert rows[g_dis][2] is None
            assert json.loads(rows[g_dis][3]) == []
    finally:
        try:
            if db_created:
                async with conn.cursor() as cur:
                    await cur.execute(f"DROP DATABASE IF EXISTS `{temp_db}`")
        finally:
            conn.close()


@pytest.mark.asyncio
async def test_guidance_box_state_machine_dedup_patrol_activity_watermark_and_readonly_queries(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """5 状态机、dedup_key 去重与关单重建、idempotency_key 幂等、巡检冷却保护、活跃水位与预留只读查 Box。"""
    stack = _make_stack(isolated_mysql, tmp_path, guidance_max_active=3)
    emp_repo: EmployeeRepository = stack["emp_repo"]
    guide_repo: GuidanceNoteRepository = stack["guide_repo"]
    guide_svc: GuidanceNoteService = stack["guide_svc"]
    event_svc: EventService = stack["event_svc"]
    manager: WispAgentManager = stack["manager"]
    try:
        emp = await emp_repo.create(
            employee_id="emp-box-1", display_name="Box员工", auth_subject="sub-box-1", wisp_tree_id="tree-box-1"
        )
        evt_id = new_uuid_v4()

        # 1. 默认 pending、dedup_key 开放态去重、idempotency_key 幂等
        n1 = await guide_svc.leave_note(
            emp.employee_id,
            topic="核对预算",
            guidance_text="顺带确认预算。",
            source_event_id=evt_id,
            idempotency_key="idem-box-1",
            dedup_key="budget-dup",
            priority=80,
            producer_agent="relay_miner",
            max_reminders=2,
            remind_interval_hours=6,
        )
        assert n1.status == "pending" and n1.priority == 80 and n1.producer_agent == "relay_miner"
        assert n1.max_reminders == 2 and n1.remind_interval_hours == 6 and n1.remind_count == 0

        # 同 idempotency_key 复用
        n1_idem = await guide_svc.leave_note(
            emp.employee_id, topic="重复", guidance_text="不应新建", idempotency_key="idem-box-1"
        )
        assert n1_idem.guidance_id == n1.guidance_id

        # 同 dedup_key 在开放态复用（即使不同 idempotency_key 也不重复占位）
        n1_dup = await guide_svc.leave_note(
            emp.employee_id, topic="再次提及", guidance_text="应去重", dedup_key="budget-dup", priority=90
        )
        assert n1_dup.guidance_id == n1.guidance_id

        # 2. in_progress 进展留痕 + 乐观锁冲突 + 活跃水位感知 last_wisp_updated_at（严格遵守 up_to）
        t_before_prog = datetime.now(timezone.utc) - timedelta(seconds=1)
        n1_prog = await guide_svc.update_from_wisp(
            emp.employee_id,
            guidance_id=n1.guidance_id,
            expected_version=n1.version,
            status="in_progress",
            note="主人表示下午核对",
        )
        assert n1_prog.status == "in_progress" and n1_prog.version == n1.version + 1
        assert n1_prog.last_wisp_updated_at is not None and n1_prog.consumed_at is None
        assert n1_prog.resolution_summary == "主人表示下午核对"
        assert len(n1_prog.progress_notes) == 1 and n1_prog.progress_notes[0].status == "in_progress"

        # 活跃水位：up_to 之前看不到，之后能看到 last_wisp_updated_at
        assert await event_svc.has_root_or_leaf_activity_since([emp.employee_id], t_before_prog) is True
        wm_before = await stack["event_repo"].get_latest_root_or_leaf_activity_at(
            [emp.employee_id], up_to=t_before_prog
        )
        assert wm_before is None
        wm_after = await stack["event_repo"].get_latest_root_or_leaf_activity_at(
            [emp.employee_id], up_to=datetime.now(timezone.utc) + timedelta(seconds=5)
        )
        assert wm_after is not None

        # 乐观锁冲突
        with pytest.raises(Exception) as exc_conf:
            await guide_svc.update_from_wisp(
                emp.employee_id,
                guidance_id=n1.guidance_id,
                expected_version=n1.version,
                status="done",
                note="过期版本",
            )
        assert getattr(exc_conf.value, "code", None) == "guidance_version_conflict"

        # done 终态
        n1_done = await guide_svc.update_from_wisp(
            emp.employee_id,
            guidance_id=n1.guidance_id,
            expected_version=n1_prog.version,
            status="done",
            note="预算已确认完成",
        )
        assert n1_done.status == "done" and n1_done.consumed_at is not None and n1_done.next_remind_at is None
        assert len(n1_done.progress_notes) == 2

        # 关单后同 dedup_key 可再次重建新任务
        n2 = await guide_svc.leave_note(
            emp.employee_id, topic="复核预算", guidance_text="二轮复核。", dedup_key="budget-dup", priority=40
        )
        assert n2.guidance_id != n1.guidance_id and n2.status == "pending"

        # failed 终态保留原因
        n2_failed = await guide_svc.update_from_wisp(
            emp.employee_id,
            guidance_id=n2.guidance_id,
            expected_version=n2.version,
            status="failed",
            note="主人暂缓拒绝讨论",
        )
        assert n2_failed.status == "failed" and n2_failed.consumed_at is not None
        assert n2_failed.resolution_summary == "主人暂缓拒绝讨论"
        with pytest.raises(Exception) as exc_term:
            await guide_svc.update_from_wisp(
                emp.employee_id,
                guidance_id=n2.guidance_id,
                expected_version=n2_failed.version,
                status="done",
                note="终态不可再转",
            )
        assert getattr(exc_term.value, "code", None) == "invalid_guidance_transition"

        # 3. 预留只读查 Box 接口
        box_all = await guide_svc.list_box_for_employee(emp.employee_id)
        assert {x.guidance_id for x in box_all} == {n1.guidance_id, n2.guidance_id}
        box_done = await guide_svc.list_box_for_employee(emp.employee_id, statuses=("done",))
        assert [x.guidance_id for x in box_done] == [n1.guidance_id]
        by_evt = await guide_svc.list_by_source_event(evt_id)
        assert [x.guidance_id for x in by_evt] == [n1.guidance_id]

        # 4. 自动巡检：TTL 过期 + max_reminders 末次冷却期不误杀、冷却过后过期
        n_ttl = await guide_svc.leave_note(
            emp.employee_id,
            topic="TTL过期项",
            guidance_text="稍后过期",
            expires_at=datetime.now(timezone.utc) + timedelta(minutes=10),
        )
        n_max = await guide_svc.leave_note(
            emp.employee_id,
            topic="次数上限项",
            guidance_text="提醒一次后等待冷却",
            max_reminders=1,
            remind_interval_hours=6,
        )
        claimed = await guide_repo.claim_due_for_injection(owner_employee_id=emp.employee_id, limit=2)
        assert {c.guidance_id for c in claimed} == {n_ttl.guidance_id, n_max.guidance_id}

        # 末次提醒当轮/冷却期内，巡检绝不提前过期 n_max
        s_now = await guide_svc.run_patrol_once()
        assert s_now.total_expired == 0
        assert s_now.open_count == 2

        # 仅推后 15 分钟：n_ttl 过 TTL 被 expired，n_max 仍在 6h 冷却期保持 pending
        s_ttl = await guide_svc.run_patrol_once(now=datetime.now(timezone.utc) + timedelta(minutes=15))
        assert s_ttl.expired_by_ttl == 1 and s_ttl.expired_by_max_reminders == 0
        ttl_after = (await guide_svc.list_box_for_employee(emp.employee_id, statuses=("expired",)))
        assert [x.guidance_id for x in ttl_after] == [n_ttl.guidance_id]

        # 推后 7 小时：n_max 末次冷却已过 -> 自动 expired
        s_max = await guide_svc.run_patrol_once(now=datetime.now(timezone.utc) + timedelta(hours=7))
        assert s_max.expired_by_max_reminders == 1 and s_max.open_count == 0
        assert len(await guide_svc.list_box_for_employee(emp.employee_id, statuses=("expired",))) == 2
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_topk_rate_limit_business_isolation_multiturn_and_zero_history_pollution(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """Top-2 限流、冷却不重放、source='business' 零注入不耗次不串槽、多工具回合续显、零历史污染与 restore 稳定性。"""
    stack = _make_stack(isolated_mysql, tmp_path, guidance_max_active=5, guidance_inject_max_per_turn=2)
    emp_repo: EmployeeRepository = stack["emp_repo"]
    guide_svc: GuidanceNoteService = stack["guide_svc"]
    manager: WispAgentManager = stack["manager"]
    chat: FakeChatProvider = stack["chat"]
    try:
        emp = await emp_repo.create(
            employee_id="emp-top2", display_name="Top2员工", auth_subject="sub-top2", wisp_tree_id="tree-top2"
        )
        # 写入 4 条不同优先级到期任务
        n_low = await guide_svc.leave_note(emp.employee_id, topic="低优D", guidance_text="正文D", priority=10)
        n_high1 = await guide_svc.leave_note(emp.employee_id, topic="高优A", guidance_text="正文A", priority=90)
        n_mid = await guide_svc.leave_note(emp.employee_id, topic="中优C", guidance_text="正文C", priority=50)
        n_high2 = await guide_svc.leave_note(emp.employee_id, topic="高优B", guidance_text="正文B", priority=90)

        # 确认重复 open/restore 不抛 StorageConflict（guidance_factory 值相等）
        a1 = await manager.get_or_open_personal_wisp(emp)
        manager._agents.pop(emp.employee_id, None)
        a2 = await manager.get_or_open_personal_wisp(emp)
        assert a1 is not None and a2 is not None

        # Turn 1：多工具回合 recall_my_context -> update_guidance_note(slot=1) -> finish_task
        # 验证第 1 轮仅注入 Top 2（高优A, 高优B）；第 2 轮仍见高优B 且 remind_count 仅 1；第 3 轮已无高优B 或仅剩已回写前状态
        seen_by_call: list[str] = []

        def _turn1_r1(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user" and "<system-guidence>" in str(m.get("content") or "")
            ]
            assert len(g_msgs) == 1
            msg = g_msgs[0]
            seen_by_call.append(msg)
            assert "<kind>action_guidance</kind>" in msg
            assert "高优A" in msg and "高优B" in msg
            assert "中优C" not in msg and "低优D" not in msg
            assert "第 1/3 次提醒" in msg
            assert "贴身助手" in msg
            assert "宁可暂缓不问" in msg
            assert "剧透" in msg
            assert "系统提示" in msg
            assert n_high1.guidance_id not in msg and n_high2.guidance_id not in msg
            return make_tool_call_completion("recall_my_context", {"query": "随便"})

        def _turn1_r2(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user" and "<system-guidence>" in str(m.get("content") or "")
            ]
            assert len(g_msgs) == 1
            msg = g_msgs[0]
            seen_by_call.append(msg)
            assert "高优A" in msg and "高优B" in msg
            return make_tool_call_completion(
                "update_guidance_note", {"slot": 1, "status": "done", "note": "主人已确认处理完毕"}
            )

        def _turn1_r3(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user"
                and "<system-guidence>" in str(m.get("content") or "")
                and "内部背景提示" in str(m.get("content") or "")
            ]
            assert len(g_msgs) == 1
            msg = g_msgs[0]
            assert "高优A" not in msg and "高优B" in msg
            return make_finish_completion("好的，已帮你处理。")

        chat.enqueue(_turn1_r1, _turn1_r2, _turn1_r3)
        t1 = await manager.submit_user_message(emp, message="帮我查一下最近的笔记")
        await t1.result()

        # 验证高优A done(remind_count=1)，高优B pending(remind_count=1)，中优C/低优D remind_count=0
        box_after_t1 = {g.guidance_id: g for g in await guide_svc.list_box_for_employee(emp.employee_id)}
        assert box_after_t1[n_high1.guidance_id].status == "done"
        assert box_after_t1[n_high1.guidance_id].remind_count == 1
        assert box_after_t1[n_high2.guidance_id].status == "pending"
        assert box_after_t1[n_high2.guidance_id].remind_count == 1
        assert box_after_t1[n_mid.guidance_id].remind_count == 0
        assert box_after_t1[n_low.guidance_id].remind_count == 0

        # 验证 records 持久化历史绝不含 <system-guidence> 内部提示文本
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT value FROM records WHERE `key` LIKE BINARY %s", (b"task:%",))
                rec_texts = [str(r[0]) for r in await cur.fetchall()]
        assert rec_texts
        for blob in rec_texts:
            assert "内部背景提示" not in blob
            assert "<system-guidence>" not in blob
            assert "高优A" not in blob
            assert "高优B" not in blob
            assert "正文A" not in blob
            assert "正文B" not in blob

        # 模拟 source="business" 通知任务：零注入 <system-guidence>、零消耗 remind_count、零串槽
        def _biz_call(messages, _tools, _idx):
            user_g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user" and "<system-guidence>" in str(m.get("content") or "")
            ]
            assert not user_g_msgs, f"source='business' 不应注入 user <system-guidence>：{user_g_msgs}"
            joined = json.dumps(messages, ensure_ascii=False)
            assert "中优C" not in joined and "低优D" not in joined
            return make_finish_completion("收到通知。")

        chat.enqueue(_biz_call)
        t_biz = await manager.submit_business_notification(emp, text="同事单向通知测试")
        await t_biz.result()
        box_after_biz = {g.guidance_id: g for g in await guide_svc.list_box_for_employee(emp.employee_id)}
        assert box_after_biz[n_mid.guidance_id].remind_count == 0
        assert box_after_biz[n_low.guidance_id].remind_count == 0

        # Turn 2（冷却期内）：高优B 仍在冷却中不重复注入，改注入接下来的中优C & 低优D
        def _turn2_call(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user"
                and "<system-guidence>" in str(m.get("content") or "")
                and "内部背景提示" in str(m.get("content") or "")
            ]
            assert len(g_msgs) == 1
            msg = g_msgs[0]
            assert "中优C" in msg and "低优D" in msg
            assert "高优A" not in msg and "高优B" not in msg
            return make_finish_completion("第二轮完成。")

        chat.enqueue(_turn2_call)
        t2 = await manager.submit_user_message(emp, message="第二轮对话")
        await t2.result()
        box_after_t2 = {g.guidance_id: g for g in await guide_svc.list_box_for_employee(emp.employee_id)}
        assert box_after_t2[n_high2.guidance_id].remind_count == 1
        assert box_after_t2[n_mid.guidance_id].remind_count == 1
        assert box_after_t2[n_low.guidance_id].remind_count == 1
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_cli_run_guidance_patrol_and_config_validation(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 run-guidance-patrol CLI 在隔离库运行成功且脱敏输出，以及 5 个新配置键边界校验。"""
    # 配置边界校验
    empty_env = tmp_path / "empty.env"
    empty_env.write_text("", encoding="utf-8")
    for k in (
        "WISP_GUIDANCE_INJECT_MAX_PER_TURN",
        "WISP_GUIDANCE_DEFAULT_REMIND_INTERVAL_HOURS",
        "WISP_GUIDANCE_DEFAULT_MAX_REMINDERS",
        "WISP_GUIDANCE_PATROL_ENABLED",
        "WISP_GUIDANCE_PATROL_INTERVAL_SECONDS",
    ):
        monkeypatch.delenv(k, raising=False)
    defaults = load_wisp_policy_settings(empty_env)
    assert defaults.guidance_inject_max_per_turn == 2
    assert defaults.guidance_default_remind_interval_hours == 12
    assert defaults.guidance_default_max_reminders == 3
    assert defaults.guidance_patrol_enabled is False
    assert defaults.guidance_patrol_interval_seconds == 300

    monkeypatch.setenv("WISP_GUIDANCE_INJECT_MAX_PER_TURN", "0")
    with pytest.raises(ValidationError):
        load_wisp_policy_settings(empty_env)
    monkeypatch.delenv("WISP_GUIDANCE_INJECT_MAX_PER_TURN", raising=False)

    # 插入一条已过 TTL 开放记录并跑真实 CLI 子进程
    emp_repo = EmployeeRepository(isolated_mysql)
    emp = await emp_repo.create(
        employee_id="emp-cli-patrol", display_name="CLI巡检", auth_subject="sub-clip", wisp_tree_id="tree-clip"
    )
    guide_repo = GuidanceNoteRepository(isolated_mysql)
    expired = await guide_repo.leave_note(
        owner_employee_id=emp.employee_id,
        topic="待巡检过期",
        guidance_text="应被 CLI 收口",
        expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
    )
    async with isolated_mysql.transaction() as cur:
        await cur.execute(
            "UPDATE wisp_guidance_notes SET expires_at = UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE WHERE guidance_id = %s",
            (expired.guidance_id,),
        )

    env_file = tmp_path / "patrol.env"
    env_file.write_text(
        f"MYSQL_HOST={isolated_mysql.settings.host}\n"
        f"MYSQL_PORT={isolated_mysql.settings.port}\n"
        f"MYSQL_DATABASE={isolated_mysql.settings.database}\n"
        f"MYSQL_USER={isolated_mysql.settings.user}\n"
        f"MYSQL_PASSWORD={isolated_mysql.settings.password.get_secret_value()}\n"
        f"AUTH_SECRET_KEY=cli-patrol-test-secret-key-32-chars\n",
        encoding="utf-8",
    )
    sub_env = dict(os.environ)
    for k in (
        "ENTRANCE_PASS_FILE",
        "LLM_ENTRANCE_PASS_FILE",
        "HY_MEMORY_ENTRANCE_PASS_FILE",
        "VOICE_ENTRANCE_PASS_FILE",
    ):
        sub_env[k] = ""
    proc = subprocess.run(
        [sys.executable, "-m", "app.cli", "run-guidance-patrol", "--env-file", str(env_file)],
        cwd=str(PROJECT_ROOT),
        env=sub_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    data = json.loads(proc.stdout)
    assert data["command"] == "run-guidance-patrol"
    assert data["expired_by_ttl"] == 1
    assert data["total_expired"] == 1
    assert isolated_mysql.settings.password.get_secret_value() not in proc.stdout


@pytest.mark.asyncio
async def test_global_system_guidance_failure_paths_zero_noise_and_retry_guidance(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """7 类高风险工具失败产出 ToolGuidance、dependency 零提示、正常空查询零噪音、8 注册项 retry_guidance 与 §2.5 全绿。"""
    stack = _make_stack(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = stack["emp_repo"]
    art_svc: ArtifactService = stack["art_svc"]
    note_svc: WorkNoteService = stack["note_svc"]
    relay_repo: RelayRepository = stack["relay_repo"]
    relay_svc: RelayService = stack["relay_svc"]
    guide_svc: GuidanceNoteService = stack["guide_svc"]
    event_svc: EventService = stack["event_svc"]
    manager: WispAgentManager = stack["manager"]
    try:
        alice = await emp_repo.create(
            employee_id="emp-sg-a", display_name="甲", auth_subject="sub-sga", wisp_tree_id="tree-sga"
        )
        bob = await emp_repo.create(
            employee_id="emp-sg-b", display_name="乙", auth_subject="sub-sgb", wisp_tree_id="tree-sgb"
        )
        # 绑定返回 False 的回调以测试已写台账但投递未确认防重放
        async def _undelivered(*_args: Any, **_kwargs: Any) -> bool:
            return False

        relay_svc.bind_callbacks(
            on_outbound_relay=_undelivered,
            on_relay_reply_receipt=_undelivered,
        )

        fg_tools = build_foreground_wisp_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=note_svc,
            artifact_service=art_svc,
            relay_service=relay_svc,
            max_hops=3,
        )
        fg_reg = ToolRegistry(list(fg_tools))
        ctx = ToolHookContext()

        # dependency 异常绝不附带 system_guidence
        dep_exec = error_execution(ServiceUnavailableError("llm_not_configured", "模型未配置"))
        assert dep_exec.result.failure_mode == "dependency"
        assert dep_exec.result.system_guidence == []

        # 正常空查询零噪音（system_guidence == []）
        empty_recall = await fg_reg.execute(
            "recall_my_context",
            fg_reg.entries["recall_my_context"].arguments_model(query="不存在"),
            hook_context=ctx,
        )
        empty_pub = await fg_reg.execute(
            "list_public_artifacts",
            fg_reg.entries["list_public_artifacts"].arguments_model(query="不存在"),
            hook_context=ctx,
        )
        empty_rel = await fg_reg.execute(
            "list_pending_relay",
            fg_reg.entries["list_pending_relay"].arguments_model(),
            hook_context=ctx,
        )
        for empty_res in (empty_recall, empty_pub, empty_rel):
            assert empty_res.result.status == "succeeded"
            assert empty_res.result.system_guidence == []

        # 1. send_wisp_message 投递未确认 -> action_guidance 防重放
        send_res = await fg_reg.execute(
            "send_wisp_message",
            fg_reg.entries["send_wisp_message"].arguments_model(
                to_employee_id=bob.employee_id, intent="ask", summary="核对接口"
            ),
            hook_context=ctx,
        )
        assert send_res.result.status == "failed"
        assert send_res.result.tool_result["code"] == "relay_delivery_failed"
        assert len(send_res.result.system_guidence) == 1
        assert "严禁再次调用 send_wisp_message" in send_res.result.system_guidence[0].message["content"]
        relay_id = send_res.result.tool_result["relay_id"]

        # 2. resolve_relay 主会话误用 reply_direct -> invalid_action；版本冲突 -> action_guidance；close 回执未确认 -> action_guidance
        bad_resolve = await fg_reg.execute(
            "resolve_relay",
            fg_reg.entries["resolve_relay"].arguments_model(
                relay_id=relay_id, action="reply_direct", reply_summary="越界直答"
            ),
            hook_context=ctx,
        )
        assert bad_resolve.result.status == "failed" and len(bad_resolve.result.system_guidence) == 1
        assert "<kind>invalid_action</kind>" in bad_resolve.result.system_guidence[0].message["content"]

        conflict_resolve = await fg_reg.execute(
            "resolve_relay",
            fg_reg.entries["resolve_relay"].arguments_model(
                relay_id=relay_id, action="close", expected_version=99
            ),
            hook_context=ctx,
        )
        assert conflict_resolve.result.status == "failed"
        assert conflict_resolve.result.failure_mode == "failed"
        assert len(conflict_resolve.result.system_guidence) == 1
        assert "<kind>action_guidance</kind>" in conflict_resolve.result.system_guidence[0].message["content"]

        close_undel = await fg_reg.execute(
            "resolve_relay",
            fg_reg.entries["resolve_relay"].arguments_model(relay_id=relay_id, action="close"),
            hook_context=ctx,
        )
        assert close_undel.result.status == "failed"
        assert close_undel.result.tool_result["code"] == "relay_receipt_delivery_failed"
        assert len(close_undel.result.system_guidence) == 1
        assert "严禁再次调用 resolve_relay" in close_undel.result.system_guidence[0].message["content"]

        # 3. inspect_artifact 他人隐藏原件拒访 -> invalid_action
        bob_priv = (
            await art_svc.upload_artifact(
                bob.employee_id, filename="priv.txt", content_bytes="乙私密内容".encode("utf-8"), visibility="private"
            )
        ).artifact
        bad_art = await fg_reg.execute(
            "inspect_artifact",
            fg_reg.entries["inspect_artifact"].arguments_model(artifact_id=bob_priv.artifact_id),
            hook_context=ctx,
        )
        assert bad_art.result.status == "failed" and len(bad_art.result.system_guidence) == 1

        # 4. update_guidance_note 无效 slot -> correctable + invalid_action
        upd_tool = build_update_guidance_note_tool(
            alice.employee_id, snapshot_getter=lambda: None, guidance_service=guide_svc
        )
        upd_reg = ToolRegistry([upd_tool])
        bad_slot = await upd_reg.execute(
            "update_guidance_note",
            upd_reg.entries["update_guidance_note"].arguments_model(slot=77, status="done", note="测试"),
            hook_context=ctx,
        )
        assert bad_slot.result.status == "failed" and bad_slot.result.failure_mode == "correctable"
        assert len(bad_slot.result.system_guidence) == 1
        assert "<kind>invalid_action</kind>" in bad_slot.result.system_guidence[0].message["content"]

        # 5. submit_stage2_findings 敏感原文拦截 -> 提示已撤销
        sub = Stage2Submission()
        sub.sealed_guard.register_chunk(
            bob.employee_id, bob_priv.artifact_id, offset=0, content_chunk="绝密合同编号ZXCV9988"
        )
        pool = FrozenAvatarPool(wisp_manager=manager, employee_repo=emp_repo)
        s2_tools = build_stage2_investigator_tools(
            run_id="r-sg",
            event_id=new_uuid_v4(),
            dry_run=True,
            avatar_pool=pool,
            artifact_service=art_svc,
            guidance_service=guide_svc,
            guidance_max_active=5,
            submission=sub,
            relay_repo=relay_repo,
        )
        s2_reg = ToolRegistry(list(s2_tools))
        bad_s2 = await s2_reg.execute(
            "submit_stage2_findings",
            s2_reg.entries["submit_stage2_findings"].arguments_model(summary="泄漏绝密合同编号ZXCV9988"),
            hook_context=ctx,
        )
        assert bad_s2.result.status == "failed" and len(bad_s2.result.system_guidence) == 1
        assert "已自动撤销" in bad_s2.result.system_guidence[0].message["content"]

        # 6. submit_trace_result DAG 守卫拦截 -> 提示已撤销
        now = datetime.now(timezone.utc)
        tr_tools = build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=now,
            default_since=now - timedelta(hours=1),
            default_lookahead_hours=72,
            allowed_frozen_relay_ids=set(),
            max_trace_nodes=20,
            max_trace_depth=6,
            relay_repo=relay_repo,
            work_note_service=note_svc,
            event_service=event_svc,
            decision=TraceDecision(),
        )
        tr_reg = ToolRegistry(list(tr_tools))
        bad_tr = await tr_reg.execute(
            "submit_trace_result",
            tr_reg.entries["submit_trace_result"].arguments_model(title=""),
            hook_context=ctx,
        )
        assert bad_tr.result.status == "failed" and len(bad_tr.result.system_guidence) == 1
        assert "已自动撤销" in bad_tr.result.system_guidence[0].message["content"]

        # 7. view_colleague_candidates 过期/不存在 result_id -> invalid_action（在 session CacheScope 内运行）
        from agent_core.core.tool.cache import CacheScope

        finder_runner = EmployeeFinderRunner(
            backend=MySQLEmployeeSearchBackend(emp_repo, relay_repo),
            runtime_getter=lambda: manager._require_runtime(),
        )
        fc_tools = build_foreground_colleague_search_tools(owner_employee_id=alice.employee_id, runner=finder_runner)
        fc_reg = ToolRegistry(list(fc_tools))
        bad_view = await fc_reg.execute(
            "view_colleague_candidates",
            fc_reg.entries["view_colleague_candidates"].arguments_model(result_id="emp-query:missing"),
            hook_context=ctx,
            session_cache=CacheScope("session"),
        )
        assert bad_view.result.status == "failed" and len(bad_view.result.system_guidence) == 1
        assert "<kind>invalid_action</kind>" in bad_view.result.system_guidence[0].message["content"]

        # 7b. find_colleague_wisp 零命中 -> succeeded 且零噪音（system_guidence == []）
        class _EmptyEmployeeBackend(MySQLEmployeeSearchBackend):
            async def list_employees(self, **kwargs: Any) -> list[Any]:  # type: ignore[override]
                return []

        empty_runner = EmployeeFinderRunner(
            backend=_EmptyEmployeeBackend(emp_repo, relay_repo),
            runtime_getter=lambda: manager._require_runtime(),
        )
        empty_fc_tools = build_foreground_colleague_search_tools(
            owner_employee_id=alice.employee_id, runner=empty_runner
        )
        empty_fc_reg = ToolRegistry(list(empty_fc_tools))
        zero_hit = await empty_fc_reg.execute(
            "find_colleague_wisp",
            empty_fc_reg.entries["find_colleague_wisp"].arguments_model(description="不存在的同事"),
            hook_context=ctx,
            session_cache=CacheScope("session"),
        )
        assert zero_hit.result.status == "succeeded"
        assert zero_hit.result.tool_result["count"] == 0
        assert zero_hit.result.system_guidence == []

        # 8. 断言全部 8 个目标注册项具备非空 retry_guidance 且全量通过 validate_tool_schemas
        restricted = build_restricted_relay_eval_tools(
            owner_employee_id=alice.employee_id,
            relay_id=new_uuid_v4(),
            work_note_service=note_svc,
            artifact_service=art_svc,
            relay_service=relay_svc,
        )
        closure_tools = build_closure_verifier_tools(
            run_id="r-sg",
            event_id=new_uuid_v4(),
            dry_run=True,
            avatar_pool=pool,
            artifact_service=art_svc,
            guidance_service=guide_svc,
            guidance_max_active=5,
            verdict=ClosureVerdict(),
        )
        all_target_regs = {
            "resolve_relay_main": {t.name: t for t in fg_tools}["resolve_relay"],
            "resolve_relay_restricted": {t.name: t for t in restricted}["resolve_relay"],
            "send_wisp_message": {t.name: t for t in fg_tools}["send_wisp_message"],
            "manage_work_note": {t.name: t for t in fg_tools}["manage_work_note"],
            "update_guidance_note": upd_tool,
            "submit_trace_result": {t.name: t for t in tr_tools}["submit_trace_result"],
            "submit_stage2_findings": {t.name: t for t in s2_tools}["submit_stage2_findings"],
            "submit_closure_verdict": {t.name: t for t in closure_tools}["submit_closure_verdict"],
        }
        assert len(all_target_regs) == 8
        for label, reg_tool in all_target_regs.items():
            assert isinstance(reg_tool.retry_guidance, str) and reg_tool.retry_guidance.strip(), (
                f"{label} 缺少非空 retry_guidance"
            )

        # 按独立视图分别全量校验 §2.5 Schema 合规（跨视图允许复用同名工具如 recall_my_context / resolve_relay）
        frozen_avatar_tools = build_frozen_avatar_custom_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=note_svc,
            relay_repo=relay_repo,
            employee_repo=emp_repo,
            artifact_service=art_svc,
            guidance_service=guide_svc,
            guidance_max_active=5,
        )
        bg_guidance_tools = build_background_guidance_tools(guidance_service=guide_svc, guidance_max_active=5)
        global_miner_tools = build_global_miner_tools(service=object(), options=RelayMinerRunOptions())  # type: ignore[arg-type]
        for view_tools in (
            [*fg_tools, upd_tool],
            list(fc_tools),
            list(restricted),
            list(frozen_avatar_tools),
            list(bg_guidance_tools),
            list(global_miner_tools),
            list(tr_tools),
            list(closure_tools),
            list(s2_tools),
        ):
            validate_tool_schemas(view_tools)

        # 9. §3.4.1 消除“幕后之手”双防线：4 条角色提示词 + 3 个写入工具 guidance_text 参数说明断言
        assert "贴身助手" in WISP_ROLE_PROMPT
        assert "语境不合宁缓勿硬问" in WISP_ROLE_PROMPT
        assert "禁剧透他人视角" in WISP_ROLE_PROMPT
        for producer_prompt in (
            FROZEN_AVATAR_ROLE_PROMPT,
            CLOSURE_VERIFIER_ROLE_PROMPT,
            STAGE2_INVESTIGATOR_ROLE_PROMPT,
        ):
            assert "前台贴身助手自发帮主人记清、防遗漏、顺手同步最新进展" in producer_prompt
            assert "后台核实 / 事件闭环 / 挖掘发现 / 审计卡点 / 查证 / 上级或某同事反映" in producer_prompt

        leave_fg_tool = build_leave_guidance_note_tool(
            owner_employee_id=alice.employee_id, guidance_service=guide_svc
        )
        leave_bg_tool = {t.name: t for t in bg_guidance_tools}["leave_employee_guidance_note"]
        leave_s2_tool = {t.name: t for t in s2_tools}["leave_scoped_guidance_note"]
        for write_tool in (leave_fg_tool, leave_bg_tool, leave_s2_tool):
            gt_desc = (
                write_tool.definition()["function"]["parameters"]["properties"]["guidance_text"]["description"]
            )
            assert "贴身助手自发帮主人记清、防遗漏" in gt_desc
            assert "上帝视角" in gt_desc
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_rework1_redaction_both_directions_and_zero_reread(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 #1：标准/紧凑/紧邻十六进制 UUID 与非 UUID auth_subject/wisp_tree_id 双向遮盖且后续轮次零查库。"""
    rand_u = uuid.uuid4()
    nonuuid_sub = "sub-real-nonuuid-99"
    nonuuid_tree = "tree-real-nonuuid-99"
    samples = [
        f"hex={rand_u.hex}",
        f"adj_std=A{rand_u}f",
        f"adj_hex=A{rand_u.hex}b",
        f"ids={nonuuid_sub} / {nonuuid_tree}",
    ]
    for fn in (redact_internal_ids, redact_guidance_display_text):
        for sample in samples:
            out = fn(sample, secret_ids=(nonuuid_sub, nonuuid_tree))
            assert str(rand_u) not in out
            assert rand_u.hex not in out
            assert nonuuid_sub not in out
            assert nonuuid_tree not in out
            assert "[已脱敏编号]" in out

    stack = _make_stack(isolated_mysql, tmp_path, guidance_max_active=5, guidance_inject_max_per_turn=2)
    emp_repo: EmployeeRepository = stack["emp_repo"]
    guide_svc: GuidanceNoteService = stack["guide_svc"]
    manager: WispAgentManager = stack["manager"]
    chat: FakeChatProvider = stack["chat"]
    try:
        emp = await emp_repo.create(
            employee_id="emp-rw1-sec",
            display_name="脱敏验证员",
            auth_subject=nonuuid_sub,
            wisp_tree_id=nonuuid_tree,
        )
        evt_uuid = new_uuid_v4()
        note = await guide_svc.leave_note(
            emp.employee_id,
            topic=f"主题 A{rand_u} / {nonuuid_sub}",
            guidance_text=f"正文 {rand_u.hex} / {nonuuid_tree} / {evt_uuid}",
            source_event_id=evt_uuid,
        )
        # 预埋含敏感标识的历史进展，确认展示阶段历史回显同样脱敏。
        hist_json = json.dumps(
            [
                {
                    "at": "2026-12-28T00:00:00Z",
                    "status": "in_progress",
                    "note": f"旧进展 {nonuuid_sub} {nonuuid_tree} {evt_uuid} {rand_u.hex} A{rand_u}",
                }
            ],
            ensure_ascii=False,
        )
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_guidance_notes SET progress_notes_json = %s WHERE guidance_id = %s",
                (hist_json, note.guidance_id),
            )

        get_calls = 0
        claim_calls = 0
        orig_get = emp_repo.get_by_id
        orig_claim = guide_svc.claim_due_for_injection

        async def _spy_get(employee_id: str) -> Any:
            nonlocal get_calls
            get_calls += 1
            return await orig_get(employee_id)

        async def _spy_claim(owner_employee_id: str, *, limit: int = 2) -> Any:
            nonlocal claim_calls
            claim_calls += 1
            return await orig_claim(owner_employee_id, limit=limit)

        emp_repo.get_by_id = _spy_get  # type: ignore[method-assign]
        guide_svc.claim_due_for_injection = _spy_claim  # type: ignore[method-assign]

        r1_snapshot: dict[str, int] = {}
        forbidden_tokens = (
            nonuuid_sub,
            nonuuid_tree,
            evt_uuid,
            evt_uuid.replace("-", ""),
            note.guidance_id,
            note.guidance_id.replace("-", ""),
            str(rand_u),
            rand_u.hex,
        )

        def _r1(messages, _tools, _idx):
            g_msgs = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user" and "<system-guidence>" in str(m.get("content") or "")
            ]
            assert len(g_msgs) == 1
            msg = g_msgs[0]
            assert "历史进展：" in msg
            for tok in forbidden_tokens:
                assert tok not in msg, f"Round 1 注入泄露敏感标识：{tok}"
            r1_snapshot["get"] = get_calls
            r1_snapshot["claim"] = claim_calls
            return make_tool_call_completion("recall_my_context", {"query": "随便"})

        def _r2(_messages, _tools, _idx):
            assert get_calls == r1_snapshot["get"]
            assert claim_calls == r1_snapshot["claim"]
            return make_tool_call_completion(
                "update_guidance_note",
                {
                    "slot": 1,
                    "status": "in_progress",
                    "note": f"已跟进 {nonuuid_sub} {nonuuid_tree} {evt_uuid} {note.guidance_id.replace('-', '')} {rand_u.hex} A{rand_u}",
                },
            )

        def _r3(_messages, _tools, _idx):
            assert get_calls == r1_snapshot["get"]
            assert claim_calls == r1_snapshot["claim"]
            return make_finish_completion("好的，已跟进。")

        chat.enqueue(_r1, _r2, _r3)
        task = await manager.submit_user_message(emp, message="帮我查下最近事项")
        await task.result()
        assert claim_calls == 1
        assert get_calls == r1_snapshot["get"]

        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT resolution_summary, progress_notes_json FROM wisp_guidance_notes WHERE guidance_id = %s",
                    (note.guidance_id,),
                )
                row = await cur.fetchone()
        assert row is not None
        res_summary = str(row[0] or "")
        prog_entries = json.loads(str(row[1] or "[]"))
        assert len(prog_entries) == 2
        latest_prog_note = str(prog_entries[-1].get("note") or "")
        assert res_summary and "[已脱敏编号]" in res_summary
        assert latest_prog_note and "[已脱敏编号]" in latest_prog_note
        for tok in forbidden_tokens:
            assert tok not in res_summary, f"resolution_summary 泄露：{tok}"
            assert tok not in latest_prog_note, f"progress_notes_json 最新回写泄露：{tok}"
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_rework1_error_execution_fallback_uuid_redaction_and_real_tool_paths(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 #1/#3：空白异常安全兜底、ToolGuidance UUID 遮盖、employee_search_incomplete 与 submit_closure_verdict 实测。"""
    u = uuid.uuid4()
    for exc in (ValueError(), ValueError("   "), InvalidInputError("bad", "   ")):
        ex = error_execution(exc)
        assert ex.result.failure_mode == "correctable"
        assert str(ex.result.tool_result["reason"]).strip()
        assert len(ex.result.system_guidence) == 1
        assert "<kind>invalid_action</kind>" in ex.result.system_guidence[0].message["content"]

    conflict_ex = error_execution(BusinessConflictError("c", ""))
    assert conflict_ex.result.failure_mode == "failed"
    assert str(conflict_ex.result.tool_result["reason"]).strip()
    assert len(conflict_ex.result.system_guidence) == 1
    assert "<kind>action_guidance</kind>" in conflict_ex.result.system_guidence[0].message["content"]

    dep_ex = error_execution(ServiceUnavailableError("d", ""))
    assert dep_ex.result.failure_mode == "dependency"
    assert str(dep_ex.result.tool_result["reason"]).strip()
    assert dep_ex.result.system_guidence == []

    uuid_ex = error_execution(ValueError(f"错误 {u} / {u.hex} / A{u}f"))
    g_text = uuid_ex.result.system_guidence[0].message["content"]
    assert str(u) not in g_text and u.hex not in g_text and "[已脱敏编号]" in g_text

    direct_g = build_tool_guidance(
        kind="action_guidance",
        reason=f"含紧凑 {u.hex}",
        required_action=f"处理 A{u}",
    )
    assert str(u) not in direct_g.message["content"]
    assert u.hex not in direct_g.message["content"]
    assert "[已脱敏编号]" in direct_g.message["content"]

    stack = _make_stack(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = stack["emp_repo"]
    relay_repo: RelayRepository = stack["relay_repo"]
    art_svc: ArtifactService = stack["art_svc"]
    guide_svc: GuidanceNoteService = stack["guide_svc"]
    manager: WispAgentManager = stack["manager"]
    chat: FakeChatProvider = stack["chat"]
    try:
        alice = await emp_repo.create(
            employee_id="emp-rw1-a", display_name="甲", auth_subject="sub-rw1a", wisp_tree_id="tree-rw1a"
        )
        await emp_repo.create(
            employee_id="emp-rw1-b", display_name="乙", auth_subject="sub-rw1b", wisp_tree_id="tree-rw1b"
        )
        from agent_core.core.tool.cache import CacheScope

        finder_runner = EmployeeFinderRunner(
            backend=MySQLEmployeeSearchBackend(emp_repo, relay_repo),
            runtime_getter=lambda: manager._require_runtime(),
        )
        fc_tools = build_foreground_colleague_search_tools(
            owner_employee_id=alice.employee_id, runner=finder_runner
        )
        fc_reg = ToolRegistry(list(fc_tools))
        # 子 Agent 未调用 submit_employee_search 直接结束 -> employee_search_incomplete + action_guidance
        chat.enqueue(make_finish_completion("没找到，忘记调用提交工具。"))
        incomplete = await fc_reg.execute(
            "find_colleague_wisp",
            fc_reg.entries["find_colleague_wisp"].arguments_model(description="乙"),
            hook_context=ToolHookContext(),
            session_cache=CacheScope("session"),
        )
        assert incomplete.result.status == "failed"
        assert incomplete.result.failure_mode == "correctable"
        assert incomplete.result.tool_result["code"] == "employee_search_incomplete"
        assert len(incomplete.result.system_guidence) == 1
        inc_msg = incomplete.result.system_guidence[0].message["content"]
        assert "<kind>action_guidance</kind>" in inc_msg
        assert "严禁编造员工 ID" in inc_msg

        # 真实 submit_closure_verdict 未问询根员工即判 confirmed_done -> 自动撤销 + ToolGuidance
        pool = FrozenAvatarPool(wisp_manager=manager, employee_repo=emp_repo)
        closure_tools = build_closure_verifier_tools(
            run_id="r-rw1-cv",
            event_id=new_uuid_v4(),
            dry_run=True,
            avatar_pool=pool,
            artifact_service=art_svc,
            guidance_service=guide_svc,
            guidance_max_active=5,
            verdict=ClosureVerdict(),
            required_root_employee_ids=(alice.employee_id,),
        )
        cl_reg = ToolRegistry(list(closure_tools))
        bad_cv = await cl_reg.execute(
            "submit_closure_verdict",
            cl_reg.entries["submit_closure_verdict"].arguments_model(
                decision="confirmed_done",
                root_confirmed=True,
                leaf_all_clear=True,
                reason="未问询即误报结案",
            ),
            hook_context=ToolHookContext(),
        )
        assert bad_cv.result.status == "failed"
        assert len(bad_cv.result.system_guidence) == 1
        assert "已自动撤销" in bad_cv.result.system_guidence[0].message["content"]
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_rework1_cli_miner_stack_defaults_and_dedup_key_validation(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 #2：_build_relay_miner_stack 透传策略默认值（7/6），且 GuidanceNoteService 拒绝空白/超长 dedup_key。"""
    custom_settings = Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix="/artisan-engine/wisp/api",
            auth_secret_key="t036-rw1-cli-stack-secret-32-chars",
        ),
        mysql=isolated_mysql.settings,
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(
            max_hops=3,
            guidance_max_active=5,
            guidance_default_remind_interval_hours=7,
            guidance_default_max_reminders=6,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )
    mysql, manager, miner_service = await _build_relay_miner_stack(custom_settings)
    try:
        emp_repo = EmployeeRepository(mysql)
        emp = await emp_repo.create(
            employee_id="emp-rw1-cli", display_name="矿工策略员工", auth_subject="sub-rw1c", wisp_tree_id="tree-rw1c"
        )
        guide_svc: GuidanceNoteService = miner_service._guidance_service
        saved = await guide_svc.leave_note(
            emp.employee_id,
            topic="策略默认值验证",
            guidance_text="验证间隔与上限。",
        )
        assert saved.remind_interval_hours == 7
        assert saved.max_reminders == 6

        # 显式空白或超长 dedup_key 必须拒绝且零写入；None 与合法键正常通过。
        before_count = len(await guide_svc.list_box_for_employee(emp.employee_id))
        for bad_key in ("", "   ", "k" * 129):
            with pytest.raises(InvalidInputError):
                await guide_svc.leave_note(
                    emp.employee_id,
                    topic="非法去重键",
                    guidance_text="不应写入。",
                    dedup_key=bad_key,
                )
        assert len(await guide_svc.list_box_for_employee(emp.employee_id)) == before_count

        ok_none = await guide_svc.leave_note(
            emp.employee_id,
            topic="无去重键",
            guidance_text="允许为空。",
            dedup_key=None,
        )
        ok_valid = await guide_svc.leave_note(
            emp.employee_id,
            topic="合法去重键",
            guidance_text="允许写入。",
            dedup_key="valid-dedup-key",
        )
        assert ok_none.dedup_key is None
        assert ok_valid.dedup_key == "valid-dedup-key"
    finally:
        await manager.close()
        await mysql.close()


@pytest.mark.asyncio
async def test_rework2_b1_cross_instance_restore_business_isolation_and_user_recovery(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #2 B1：跨实例恢复未领取持久 business 队列零注入零耗次，恢复 user 正常注入且仅首轮读源。"""
    import asyncio
    from unittest.mock import patch

    import agent_core.sessions

    from app.agent.wisp.runtime import _WispBoxRequestGuidance

    s1 = _make_stack(isolated_mysql, tmp_path / "m1", guidance_max_active=5, guidance_inject_max_per_turn=2)
    s2 = _make_stack(isolated_mysql, tmp_path / "m2", guidance_max_active=5, guidance_inject_max_per_turn=2)
    s3 = _make_stack(isolated_mysql, tmp_path / "m3", guidance_max_active=5, guidance_inject_max_per_turn=2)
    m1: WispAgentManager = s1["manager"]
    m2: WispAgentManager = s2["manager"]
    m3: WispAgentManager = s3["manager"]
    emp_repo: EmployeeRepository = s1["emp_repo"]
    guide_svc: GuidanceNoteService = s1["guide_svc"]
    try:
        emp = await emp_repo.create(
            employee_id="emp-rw2-b1",
            display_name="跨实例员工",
            auth_subject="sub-rw2-b1",
            wisp_tree_id="tree-rw2-b1",
        )
        note = await guide_svc.leave_note(
            emp.employee_id,
            topic="待恢复核对",
            guidance_text="跨实例恢复验证正文。",
        )

        # Case A：m1 入队 business 但未唤醒 -> m2 恢复消费持久队列 -> 0 注入 0 耗次。
        await m1.get_or_open_personal_wisp(emp)
        biz_done = asyncio.Event()

        def _m2_biz(messages, _tools, _idx):
            user_g = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user" and "<system-guidence>" in str(m.get("content") or "")
            ]
            assert not user_g, f"跨实例恢复 business 不应注入纸条：{user_g}"
            biz_done.set()
            return make_finish_completion("收到跨实例恢复业务通知。")

        s2["chat"].enqueue(_m2_biz)
        with patch.object(agent_core.sessions.Session, "_wake", lambda self: None):
            await m1.submit_business_notification(emp, text="恢复测试通知")
        await m2.get_or_open_personal_wisp(emp)
        await asyncio.wait_for(biz_done.wait(), timeout=10.0)
        for _ in range(100):
            tv = await m2.get_tree_view(emp)
            if tv is not None and tv.active is None and tv.nodes and tv.nodes[-1].status == "complete":
                break
            await asyncio.sleep(0.05)
        tv_biz = await m2.get_tree_view(emp)
        assert tv_biz is not None and tv_biz.active is None
        assert tv_biz.nodes[-1].source == "business" and tv_biz.nodes[-1].status == "complete"
        assert len(s2["chat"].calls) == 1
        after_biz = {g.guidance_id: g for g in await guide_svc.list_box_for_employee(emp.employee_id)}
        assert after_biz[note.guidance_id].remind_count == 0
        assert after_biz[note.guidance_id].status == "pending"

        # Case B：无活跃任务时保守禁用（0 注入 0 耗次）。
        idle_guard = _WispBoxRequestGuidance(manager=m2, employee_id=emp.employee_id)
        assert await idle_guard.before_request(1) is None
        after_idle = {g.guidance_id: g for g in await guide_svc.list_box_for_employee(emp.employee_id)}
        assert after_idle[note.guidance_id].remind_count == 0

        # Case C：m1 入队 user 但未唤醒 -> m3 恢复消费持久队列 -> 正常注入，且仅首轮读源与 claim。
        await m2.close()
        resolve_calls = 0
        claim_calls = 0
        orig_resolve = m3._resolve_active_task_source
        orig_claim = s3["guide_svc"].claim_due_for_injection

        async def _spy_resolve(tree_id: str) -> str | None:
            nonlocal resolve_calls
            resolve_calls += 1
            return await orig_resolve(tree_id)

        async def _spy_claim(owner_employee_id: str, *, limit: int = 2) -> Any:
            nonlocal claim_calls
            claim_calls += 1
            return await orig_claim(owner_employee_id, limit=limit)

        m3._resolve_active_task_source = _spy_resolve  # type: ignore[method-assign]
        s3["guide_svc"].claim_due_for_injection = _spy_claim  # type: ignore[method-assign]

        user_done = asyncio.Event()

        def _m3_u1(messages, _tools, _idx):
            user_g = [
                str(m.get("content") or "")
                for m in messages
                if m.get("role") == "user" and "<system-guidence>" in str(m.get("content") or "")
            ]
            assert len(user_g) == 1
            assert "待恢复核对" in user_g[0]
            assert resolve_calls == 1 and claim_calls == 1
            return make_tool_call_completion("recall_my_context", {"query": "随便"})

        def _m3_u2(_messages, _tools, _idx):
            assert resolve_calls == 1 and claim_calls == 1
            user_done.set()
            return make_finish_completion("恢复用户消息处理完成。")

        s3["chat"].enqueue(_m3_u1, _m3_u2)
        with patch.object(agent_core.sessions.Session, "_wake", lambda self: None):
            await m1.submit_user_message(emp, message="恢复用户消息")
        await m3.get_or_open_personal_wisp(emp)
        await asyncio.wait_for(user_done.wait(), timeout=10.0)
        for _ in range(100):
            tv = await m3.get_tree_view(emp)
            if tv is not None and tv.active is None and len(tv.nodes) >= 2 and tv.nodes[-1].status == "complete":
                break
            await asyncio.sleep(0.05)
        tv_user = await m3.get_tree_view(emp)
        assert tv_user is not None and tv_user.active is None
        assert tv_user.nodes[-1].source == "user" and tv_user.nodes[-1].status == "complete"
        assert resolve_calls == 1 and claim_calls == 1
        after_user = {g.guidance_id: g for g in await guide_svc.list_box_for_employee(emp.employee_id)}
        assert after_user[note.guidance_id].remind_count == 1
    finally:
        await m1.close()
        await m2.close()
        await m3.close()


@pytest.mark.asyncio
async def test_rework2_b2_mixed_concurrent_patrol_zero_deadlocks(
    isolated_mysql: MySQLResource,
) -> None:
    """REWORK #2 B2：6 连接池（maxsize=8）、6 员工、12 轮并发混合 leave/leave/claim/patrol 零 1213 死锁与零重复耗次。"""
    import asyncio

    pool_db = MySQLResource(isolated_mysql.settings)
    await pool_db.start(minsize=6, maxsize=8)
    try:
        emp_repo = EmployeeRepository(pool_db)
        guide_repo = GuidanceNoteRepository(pool_db, max_active=20)
        guide_svc = GuidanceNoteService(guide_repo)
        emp_ids = [f"emp-rw2-c{i}" for i in range(6)]
        for eid in emp_ids:
            await emp_repo.create(
                employee_id=eid,
                display_name=eid,
                auth_subject=f"sub-{eid}",
                wisp_tree_id=f"tree-{eid}",
            )
            # 预埋 1 条已过期开放记录，确保巡检在并发窗口内真实执行过期更新。
            seeded = await guide_repo.leave_note(
                owner_employee_id=eid,
                topic="待并发过期",
                guidance_text="应被巡检收口",
                expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
            )
            async with pool_db.transaction() as cur:
                await cur.execute(
                    "UPDATE wisp_guidance_notes SET expires_at = UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE WHERE guidance_id = %s",
                    (seeded.guidance_id,),
                )

        # 运行 2 组 × 12 轮 × 6 员工 × [leave, leave, claim, patrol] = 576 次混合并发调用。
        total_claimed_count = 0
        for group_idx in range(2):
            for round_idx in range(1, 13):
                key = f"{group_idx}-{round_idx}" if group_idx else str(round_idx)
                tasks: list[Any] = []
                for eid in emp_ids:
                    tasks.append(
                        guide_svc.leave_note(
                            eid,
                            topic=f"并发主题-{key}",
                            guidance_text="并发正文",
                            idempotency_key=key,
                            dedup_key=key,
                        )
                    )
                    tasks.append(
                        guide_svc.leave_note(
                            eid,
                            topic=f"并发主题-{key}",
                            guidance_text="并发正文",
                            idempotency_key=key,
                            dedup_key=key,
                        )
                    )
                    tasks.append(guide_svc.claim_due_for_injection(eid, limit=2))
                    tasks.append(guide_svc.run_patrol_once())
                results = await asyncio.gather(*tasks)
                for idx in range(0, len(results), 4):
                    claimed_batch = results[idx + 2]
                    total_claimed_count += len(claimed_batch)
            if group_idx == 0:
                # 清理第 1 组新增记录（保留 max_active=20 余量），或核对第 1 组精确数量与耗次。
                sum_rem = 0
                for eid in emp_ids:
                    rows = await guide_svc.list_box_for_employee(eid, limit=50)
                    open_non_exp = [r for r in rows if r.status in ("pending", "in_progress")]
                    assert len(open_non_exp) == 12
                    exp_rows = [r for r in rows if r.status == "expired"]
                    assert len(exp_rows) == 1
                    for r in rows:
                        assert r.remind_count <= r.max_reminders
                    sum_rem += sum(r.remind_count for r in rows)
                assert sum_rem == total_claimed_count
                # 关闭第 1 组开放项，避免第 2 组触发 max_active=20。
                async with pool_db.transaction() as cur:
                    await cur.execute("UPDATE wisp_guidance_notes SET status = 'done' WHERE status IN ('pending', 'in_progress')")
        # 复核第 2 组结束后无任何重复耗次或丢失更新。
        total_sum_rem = 0
        for eid in emp_ids:
            rows = await guide_svc.list_box_for_employee(eid, limit=100)
            for r in rows:
                assert r.remind_count <= r.max_reminders
            total_sum_rem += sum(r.remind_count for r in rows)
        assert total_sum_rem == total_claimed_count
    finally:
        await pool_db.close()


@pytest.mark.asyncio
async def test_t037_orphan_guidance_006_to_007_migration_and_double_patrol() -> None:
    """T-037（关闭 T-036 B1）：旧库 006→007 迁移含孤儿任务，连续两次 run_patrol_once() 准确收口且幂等。"""
    from app.config.database import MySQLSettings

    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password

    init_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "init"
    sql_001 = (init_dir / "001-agent-core-schema.sql").read_text(encoding="utf-8")
    sql_002 = (init_dir / "002-wisp-schema.sql").read_text(encoding="utf-8")
    pre_007_sql_002 = (
        sql_002.replace(
            "    status VARCHAR(32) NOT NULL DEFAULT 'pending',\n",
            "    status VARCHAR(32) NOT NULL DEFAULT 'active',\n",
            1,
        )
        .replace(
            "    producer_agent VARCHAR(64) NOT NULL DEFAULT 'frozen_avatar',\n"
            "    priority TINYINT NOT NULL DEFAULT 50,\n"
            "    dedup_key VARCHAR(128) COLLATE utf8mb4_bin NULL,\n"
            "    remind_interval_hours INT NOT NULL DEFAULT 12,\n"
            "    max_reminders INT NOT NULL DEFAULT 3,\n"
            "    remind_count INT NOT NULL DEFAULT 0,\n"
            "    next_remind_at DATETIME(6) NULL,\n"
            "    last_reminded_at DATETIME(6) NULL,\n"
            "    last_wisp_updated_at DATETIME(6) NULL,\n"
            "    progress_notes_json JSON NULL,\n"
            "    resolution_summary TEXT NULL,\n",
            "",
            1,
        )
        .replace(
            "    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key),\n"
            "    KEY idx_wisp_guidance_box_inject (employee_id, status, next_remind_at, priority, created_at),\n"
            "    KEY idx_wisp_guidance_patrol (status, expires_at, next_remind_at),\n"
            "    KEY idx_wisp_guidance_dedup (employee_id, dedup_key, status)\n",
            "    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key)\n",
            1,
        )
    )
    mig_007 = _split_sql(
        (PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations" / "007-guidance-box.sql").read_text(
            encoding="utf-8"
        )
    )
    temp_db = f"wisp_test_t037_{uuid.uuid4().hex[:8]}"
    conn = await asyncmy.connect(
        host=host, port=port, user="root", password=root_password, connect_timeout=5, autocommit=True
    )
    temp_mysql: MySQLResource | None = None
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"CREATE DATABASE `{temp_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
            await cur.execute(f"USE `{temp_db}`")
            for stmt in _split_sql(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql(pre_007_sql_002):
                await cur.execute(stmt)

            g_ttl, g_exhaust, g_open = new_uuid_v4(), new_uuid_v4(), new_uuid_v4()
            # 006 基线插入无员工主表行的 TTL 已过期 active 孤儿任务
            await cur.execute(
                "INSERT INTO wisp_guidance_notes "
                "(guidance_id, employee_id, topic, guidance_text, status, expires_at, consumed_at, version, created_at, updated_at) "
                "VALUES (%s, 'emp-orphan-ttl', '孤儿TTL', '应被收口', 'active', "
                "UTC_TIMESTAMP(6) - INTERVAL 1 DAY, NULL, 1, UTC_TIMESTAMP(6) - INTERVAL 2 DAY, UTC_TIMESTAMP(6) - INTERVAL 2 DAY)",
                (g_ttl,),
            )

            # 连续执行 007 两次确认幂等与状态迁移 active -> pending
            for _ in range(2):
                for stmt in mig_007:
                    await cur.execute(stmt)
            await cur.execute(
                "SELECT status, version FROM wisp_guidance_notes WHERE guidance_id = %s",
                (g_ttl,),
            )
            migrated_row = await cur.fetchone()
            assert migrated_row == ("pending", 1)

            # 再插入 1 条提醒耗尽且末次冷却已过的孤儿 in_progress 任务 + 1 条未过期未耗尽且到期的孤儿 pending 任务
            await cur.execute(
                "INSERT INTO wisp_guidance_notes "
                "(guidance_id, employee_id, topic, guidance_text, status, expires_at, consumed_at, "
                "producer_agent, priority, dedup_key, remind_interval_hours, max_reminders, remind_count, "
                "next_remind_at, last_reminded_at, last_wisp_updated_at, progress_notes_json, resolution_summary, "
                "version, created_at, updated_at) "
                "VALUES "
                "(%s, 'emp-orphan-exhaust', '孤儿耗尽', '冷却已过', 'in_progress', NULL, NULL, "
                "'frozen_avatar', 50, NULL, 12, 3, 3, UTC_TIMESTAMP(6) - INTERVAL 1 HOUR, "
                "UTC_TIMESTAMP(6) - INTERVAL 13 HOUR, NULL, JSON_ARRAY(), NULL, 1, "
                "UTC_TIMESTAMP(6) - INTERVAL 2 DAY, UTC_TIMESTAMP(6) - INTERVAL 13 HOUR),"
                "(%s, 'emp-orphan-open', '孤儿开放', '未过期未耗尽', 'pending', UTC_TIMESTAMP(6) + INTERVAL 2 DAY, NULL, "
                "'frozen_avatar', 50, NULL, 12, 3, 0, UTC_TIMESTAMP(6) - INTERVAL 5 MINUTE, "
                "NULL, NULL, JSON_ARRAY(), NULL, 1, UTC_TIMESTAMP(6) - INTERVAL 1 HOUR, UTC_TIMESTAMP(6) - INTERVAL 1 HOUR)",
                (g_exhaust, g_open),
            )

        temp_mysql = MySQLResource(
            MySQLSettings(host=host, port=port, database=temp_db, user="root", password=root_password)
        )
        await temp_mysql.start(minsize=1, maxsize=2)
        repo = GuidanceNoteRepository(temp_mysql)

        first = await repo.run_patrol_once()
        assert first.expired_by_ttl == 1
        assert first.expired_by_max_reminders == 1
        assert first.total_expired == 2
        assert first.open_count == 1
        assert first.due_count == 1

        async with temp_mysql.connection() as check_conn:
            async with check_conn.cursor() as cur:
                await cur.execute(
                    "SELECT guidance_id, status, version, next_remind_at FROM wisp_guidance_notes "
                    "WHERE guidance_id IN (%s, %s, %s)",
                    (g_ttl, g_exhaust, g_open),
                )
                rows1 = {r[0]: (r[1], int(r[2]), r[3]) for r in await cur.fetchall()}
        assert rows1[g_ttl] == ("expired", 2, None)
        assert rows1[g_exhaust] == ("expired", 2, None)
        assert rows1[g_open][0] == "pending" and rows1[g_open][1] == 1

        second = await repo.run_patrol_once()
        assert second.expired_by_ttl == 0
        assert second.expired_by_max_reminders == 0
        assert second.total_expired == 0
        assert second.open_count == 1
        assert second.due_count == 1

        async with temp_mysql.connection() as check_conn:
            async with check_conn.cursor() as cur:
                await cur.execute(
                    "SELECT guidance_id, status, version, next_remind_at FROM wisp_guidance_notes "
                    "WHERE guidance_id IN (%s, %s, %s)",
                    (g_ttl, g_exhaust, g_open),
                )
                rows2 = {r[0]: (r[1], int(r[2]), r[3]) for r in await cur.fetchall()}
        assert rows2[g_ttl] == ("expired", 2, None)
        assert rows2[g_exhaust] == ("expired", 2, None)
        assert rows2[g_open][0] == "pending" and rows2[g_open][1] == 1
    finally:
        if temp_mysql is not None:
            await temp_mysql.close()
        try:
            async with conn.cursor() as cur:
                await cur.execute(f"DROP DATABASE IF EXISTS `{temp_db}`")
        finally:
            conn.close()


@pytest.mark.asyncio
async def test_t037_orphan_and_normal_employee_mixed_concurrent_patrol_zero_deadlocks(
    isolated_mysql: MySQLResource,
) -> None:
    """T-037：孤儿任务与正常员工混合高并发巡检/留条/认领压测，断言零 1213 死锁且每条到期任务仅过期一次。"""
    import asyncio

    pool_db = MySQLResource(isolated_mysql.settings)
    await pool_db.start(minsize=6, maxsize=8)
    try:
        emp_repo = EmployeeRepository(pool_db)
        guide_repo = GuidanceNoteRepository(pool_db, max_active=20)
        guide_svc = GuidanceNoteService(guide_repo)

        normal_ids = [f"emp-t037-n{i}" for i in range(4)]
        normal_expired_ids: list[str] = []
        for eid in normal_ids:
            await emp_repo.create(
                employee_id=eid,
                display_name=eid,
                auth_subject=f"sub-{eid}",
                wisp_tree_id=f"tree-{eid}",
            )
            seeded = await guide_repo.leave_note(
                owner_employee_id=eid,
                topic="正常待过期",
                guidance_text="应被收口",
                expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
            )
            normal_expired_ids.append(seeded.guidance_id)
            async with pool_db.transaction() as cur:
                await cur.execute(
                    "UPDATE wisp_guidance_notes SET expires_at = UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE WHERE guidance_id = %s",
                    (seeded.guidance_id,),
                )

        orphan_ids: list[str] = []
        async with pool_db.transaction() as cur:
            for oi in range(4):
                o_emp = f"emp-t037-orphan-{oi}"
                for j in range(2):
                    gid_ttl = new_uuid_v4()
                    gid_exh = new_uuid_v4()
                    orphan_ids.extend([gid_ttl, gid_exh])
                    await cur.execute(
                        "INSERT INTO wisp_guidance_notes "
                        "(guidance_id, employee_id, topic, guidance_text, status, expires_at, consumed_at, "
                        "producer_agent, priority, dedup_key, remind_interval_hours, max_reminders, remind_count, "
                        "next_remind_at, last_reminded_at, last_wisp_updated_at, progress_notes_json, resolution_summary, "
                        "version, created_at, updated_at) "
                        "VALUES "
                        "(%s, %s, %s, '孤儿TTL并发', 'pending', UTC_TIMESTAMP(6) - INTERVAL 1 HOUR, NULL, "
                        "'frozen_avatar', 50, NULL, 12, 3, 0, UTC_TIMESTAMP(6) - INTERVAL 2 HOUR, "
                        "NULL, NULL, JSON_ARRAY(), NULL, 1, UTC_TIMESTAMP(6) - INTERVAL 3 HOUR, UTC_TIMESTAMP(6) - INTERVAL 3 HOUR),"
                        "(%s, %s, %s, '孤儿耗尽并发', 'in_progress', NULL, NULL, "
                        "'frozen_avatar', 50, NULL, 12, 3, 3, UTC_TIMESTAMP(6) - INTERVAL 1 HOUR, "
                        "UTC_TIMESTAMP(6) - INTERVAL 13 HOUR, NULL, JSON_ARRAY(), NULL, 1, UTC_TIMESTAMP(6) - INTERVAL 2 DAY, UTC_TIMESTAMP(6) - INTERVAL 13 HOUR)",
                        (gid_ttl, o_emp, f"ttl-{oi}-{j}", gid_exh, o_emp, f"exh-{oi}-{j}"),
                    )
        assert len(orphan_ids) == 16

        for round_idx in range(1, 9):
            key = f"t037-{round_idx}"
            tasks: list[Any] = []
            for eid in normal_ids:
                tasks.append(
                    guide_svc.leave_note(
                        eid,
                        topic=f"并发-{key}",
                        guidance_text="正文",
                        idempotency_key=key,
                        dedup_key=key,
                    )
                )
                tasks.append(
                    guide_svc.leave_note(
                        eid,
                        topic=f"并发-{key}",
                        guidance_text="正文",
                        idempotency_key=key,
                        dedup_key=key,
                    )
                )
                tasks.append(guide_svc.claim_due_for_injection(eid, limit=2))
            for _ in range(6):
                tasks.append(guide_svc.run_patrol_once())
            await asyncio.gather(*tasks)

        target_ids = normal_expired_ids + orphan_ids
        ph = ",".join(["%s"] * len(target_ids))
        async with pool_db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT guidance_id, status, version, next_remind_at FROM wisp_guidance_notes WHERE guidance_id IN ({ph})",
                    tuple(target_ids),
                )
                final_rows = {r[0]: (r[1], int(r[2]), r[3]) for r in await cur.fetchall()}
        assert len(final_rows) == 20
        for gid in target_ids:
            assert final_rows[gid] == ("expired", 2, None), f"任务 {gid} 收口状态异常：{final_rows[gid]}"
    finally:
        await pool_db.close()
