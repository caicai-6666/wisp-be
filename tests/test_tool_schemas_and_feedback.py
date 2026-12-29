"""全量工具 JSON Schema 递归审计（含实际发给 provider 的三种视图与数组 items）及 FeedbackOnlyHook 测试。"""

from __future__ import annotations

import inspect
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from agent_core import ToolRegistry, local_token_counter
from agent_core.agent import FinishTask, build_builtin_registrations
from agent_core.core.json_codec import ModelActionRejected
from agent_core.core.runtime import budget
from agent_core.core.tool.cache import CacheScope
from agent_core.core.tool.hooks import ToolHookContext
from agent_core.core.tool.registry import check_descriptions
from agent_core.core.workspace import WorkspacePayload
from agent_core.hy_memory import HyMemoryConfig, HyMemoryEngine, build_hy_memory_tools
from agent_core.inbox import build_read_inbox_messages_tool

from app.agent.wisp import WispAgentManager
from app.config import Settings, load_settings
from app.config.app import AppSettings
from app.config.llm import LLMSettings
from app.config.mcp_conch import McpConchSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.agent.employee_finder import (
    BACKSTAGE_EMPLOYEE_CACHE_POOL,
    EmployeeCandidatePool,
    EmployeeFinderOutcome,
    EmployeeFinderSubmission,
    FOREGROUND_EMPLOYEE_CACHE_POOL,
    MySQLEmployeeSearchBackend,
    build_employee_finder_sub_tools,
)
from app.agent.relay_miner.contracts import RelayMinerRunOptions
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
from app.agent.wisp.tool import (
    build_background_guidance_tools,
    build_foreground_wisp_tools,
    build_frozen_avatar_custom_tools,
    build_leave_guidance_note_tool,
    build_report_user_need_tool,
    build_restricted_relay_eval_tools,
    build_update_guidance_note_tool,
    build_wisp_finish_task_tool,
)
from app.agent.wisp.tool.recall import RecallMyContextArguments, RestrictedRecallMyContextArguments
from app.agent.wisp.tool.relay import ResolveRelayArguments, RestrictedResolveRelayArguments
from app.tool import (
    SchemaEnrichedRegisteredTool,
    enrich_registered_tool,
    validate_tool_definitions,
)
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_FORBIDDEN_FIELDS = {"owner_employee_id", "wisp_tree_id", "auth_subject"}
_FORBIDDEN_TOOLS = {"search_memory", "view_memory_query", "create_reminder", "list_reminders", "delete_reminder"}


_PUBLIC_FILTER_ALLOWLIST = {"list_public_artifacts": {"owner_employee_id"}}


def _assert_definitions_clean(definitions: list[dict]) -> None:
    validate_tool_definitions(definitions)
    names = [d["function"]["name"] for d in definitions]
    assert len(names) == len(set(names)), f"存在重复工具名：{names}"
    assert not (set(names) & _FORBIDDEN_TOOLS), f"存在禁用的内置工具：{set(names) & _FORBIDDEN_TOOLS}"
    for defn in definitions:
        tool_name = defn["function"]["name"]
        allowed = _PUBLIC_FILTER_ALLOWLIST.get(tool_name, set())
        raw_json = json.dumps(defn["function"]["parameters"], ensure_ascii=False)
        for bad in _FORBIDDEN_FIELDS:
            if bad in allowed:
                continue
            assert f'"{bad}"' not in raw_json, f"{tool_name} Schema 泄露禁用字段 {bad}"


def test_all_foreground_and_reserved_tool_schemas(tmp_path: Path) -> None:
    """静态验证富化后 16 个 Wisp 业务工具（含 view_artifact_pdf）+ 8 hy-memory + 3 workspace + finish_task + read_inbox_messages + report_user_need + leave_guidance_note。"""
    dummy_db = object()
    policy = WispPolicySettings()
    emp_repo = EmployeeRepository(dummy_db)  # type: ignore[arg-type]
    art_repo = ArtifactRepository(dummy_db)  # type: ignore[arg-type]
    note_repo = WorkNoteRepository(dummy_db)  # type: ignore[arg-type]
    relay_repo = RelayRepository(dummy_db)  # type: ignore[arg-type]
    guide_repo = GuidanceNoteRepository(dummy_db)  # type: ignore[arg-type]

    work_note_service = WorkNoteService(note_repo, data_dir=tmp_path / "data")
    artifact_service = ArtifactService(art_repo, data_dir=tmp_path, policy=policy)
    relay_service = RelayService(emp_repo, relay_repo, policy=policy, artifact_service=artifact_service)
    guidance_service = GuidanceNoteService(guide_repo)

    hm_client = FakeHyMemoryClient()
    engine = HyMemoryEngine(
        HyMemoryConfig(enabled=True, storage_dir=tmp_path / "hm", workspace_id="wisp"),
        client_factory=make_fake_hy_memory_factory(hm_client),
    )
    user_memory = engine.scope(user_id="emp-a", workspace_id="wisp", agent_id="wisp")
    hm_tools = tuple(
        enrich_registered_tool(
            t,
            {
                "tags": "单条简短关键词标签文本。",
                "run_ids": "单条已完成工作轮次句柄 run_id。",
            },
        )
        for t in build_hy_memory_tools(user_memory, preset="full", allow_current_turn_archive=True)
    )
    assert len(hm_tools) == 8

    wisp_tools = build_foreground_wisp_tools(
        owner_employee_id="emp-a",
        work_note_service=work_note_service,
        artifact_service=artifact_service,
        relay_service=relay_service,
        max_hops=3,
    )
    assert len(wisp_tools) == 16
    assert "view_artifact_pdf" in {t.name for t in wisp_tools}

    ws_item_map = {
        "$defs.ExplorationResult.information_ids": "结论引用的单个已有已知信息 ID。",
        "$defs.WorkspaceExploredDirection.information_ids": "结论引用的单个已有已知信息 ID。",
        "value.anyOf[1]": "替换目标列表时的单个已有已知信息 ID。",
    }
    workspace_tools = tuple(
        enrich_registered_tool(t, ws_item_map)
        for t in build_builtin_registrations()
        if t.name in {"workspace_add", "workspace_replace", "workspace_delete"}
    )
    assert len(workspace_tools) == 3

    finish_tool = FinishTask().build_registration()
    inbox_tool = build_read_inbox_messages_tool(object())  # type: ignore[arg-type]

    full_bundle = (*workspace_tools, *wisp_tools, *hm_tools, finish_tool, inbox_tool)
    _assert_definitions_clean([t.definition() for t in full_bundle])

    restricted_tools = build_restricted_relay_eval_tools(
        owner_employee_id="emp-a",
        relay_id=str(uuid.uuid4()),
        work_note_service=work_note_service,
        artifact_service=artifact_service,
        relay_service=relay_service,
    )
    restricted_names = {t.name for t in restricted_tools}
    assert "view_artifact_pdf" not in restricted_names
    assert "report_user_need" not in restricted_names
    _assert_definitions_clean([t.definition() for t in restricted_tools])

    report_user_need_tool = build_report_user_need_tool(
        owner_employee_id="emp-a",
        raw_caller_role="工程师",
        mcp_client=dummy_db,  # type: ignore[arg-type]
        mcp_settings=McpConchSettings(),
    )
    report_user_need_defn = report_user_need_tool.definition()
    _assert_definitions_clean([report_user_need_defn])
    raw_user_need_params = json.dumps(report_user_need_defn["function"]["parameters"], ensure_ascii=False)
    assert '"caller_role"' not in raw_user_need_params
    assert '"caller_app"' not in raw_user_need_params

    leave_tool = build_leave_guidance_note_tool(owner_employee_id="emp-a", guidance_service=guidance_service)
    assert "leave_guidance_note" not in {t.name for t in full_bundle}
    _assert_definitions_clean([leave_tool.definition()])
    bg_guidance_tools = build_background_guidance_tools(guidance_service=guidance_service, guidance_max_active=5)
    assert {t.name for t in bg_guidance_tools} == {"list_employee_guidance_notes", "leave_employee_guidance_note"}
    _assert_definitions_clean([t.definition() for t in bg_guidance_tools])


@pytest.mark.asyncio
async def test_actual_provider_tool_schemas_across_all_three_views(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """捕获实际传给 FakeChatProvider 的三种视图 tools 载荷，严格验证数量、无 read_inbox_messages 泄漏与零缺失 items/properties 描述。"""
    base = load_settings()
    settings = Settings(
        app=AppSettings(data_dir=tmp_path / "data", auth_secret_key="schema-test-secret-key-32-chars"),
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
    work_note_svc = WorkNoteService(note_repo, data_dir=tmp_path / "data")
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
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
            employee_id="emp-sc-a",
            display_name="SchemaAlice",
            auth_subject="sub-sc-a",
            wisp_tree_id="tree-sc-a",
        )
        bob = await emp_repo.create(
            employee_id="emp-sc-b",
            display_name="SchemaBob",
            auth_subject="sub-sc-b",
            wisp_tree_id="tree-sc-b",
        )
        relay = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="核对接口规范",
        )

        # 视图 1：主个人 Wisp（Forge 关闭默认 30 个函数：29 静态 + 1 动态，含 6 新笔记工具、manage_my_artifact、view_artifact_pdf 与自定义 finish_task）
        chat.enqueue(make_finish_completion("主视图完成"))
        t1 = await manager.submit_user_message(alice, message="你好")
        await t1.result()
        main_tools = chat.calls[-1]["tools"]
        assert main_tools is not None and len(main_tools) == 30
        main_names = {t["function"]["name"] for t in main_tools}
        assert "read_inbox_messages" in main_names
        assert "update_guidance_note" in main_names
        assert "ack_guidance_asked" not in main_names
        assert "view_colleague_candidates" in main_names
        assert "list_public_artifacts" in main_names
        assert "manage_my_artifact" in main_names
        assert "view_artifact_pdf" in main_names
        assert "artisan_conch" not in main_names
        assert "report_user_need" not in main_names
        assert "leave_guidance_note" not in main_names
        assert {
            "list_work_notes",
            "read_work_note",
            "create_work_note",
            "edit_work_note",
            "manage_work_note",
            "search_work_notes",
        } <= main_names
        _assert_definitions_clean(main_tools)

        # 视图 2：方案 A 受限评估（仅 4 个函数，显式禁用 read_inbox_messages、update_guidance_note、view_artifact_pdf 与 report_user_need）
        chat.enqueue(make_finish_completion("受限视图完成"))
        await manager.evaluate_inbound_relay_restricted(bob, relay)
        restricted_tools = chat.calls[-1]["tools"]
        assert restricted_tools is not None
        restricted_names = {t["function"]["name"] for t in restricted_tools}
        assert restricted_names == {
            "recall_my_context",
            "read_shareable_work_note",
            "resolve_relay",
            "finish_task",
        }
        assert "read_inbox_messages" not in restricted_names
        assert "update_guidance_note" not in restricted_names
        assert "view_artifact_pdf" not in restricted_names
        assert "report_user_need" not in restricted_names
        _assert_definitions_clean(restricted_tools)

        # 视图 3：冻结分身（7 项自定义 + 3 只读记忆 + finish_task 共 11 个函数，含轻目录+按行翻阅与 4A 原件只读）
        chat.enqueue(make_finish_completion("冻结视图完成"))
        await manager.consult_frozen_avatar(alice, question="检查可跟进事项")
        frozen_tools = chat.calls[-1]["tools"]
        assert frozen_tools is not None
        frozen_names = {t["function"]["name"] for t in frozen_tools}
        assert frozen_names == {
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
        forbidden_on_frozen = {
            "read_inbox_messages",
            "workspace_add",
            "workspace_replace",
            "workspace_delete",
            "send_wisp_message",
            "resolve_relay",
            "find_colleague_wisp",
            "create_work_note",
            "edit_work_note",
            "manage_work_note",
            "append_work_note",
            "mark_correction_or_withdraw",
            "update_guidance_note",
            "ack_guidance_asked",
            "write_memory",
            "archive_memory",
            "delete_memory",
            "view_artifact_pdf",
            "artisan_conch",
            "report_user_need",
        }
        assert not (frozen_names & forbidden_on_frozen)
        _assert_definitions_clean(frozen_tools)
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_feedback_only_hooks_render_readable_chinese_without_json_shell(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """逐一实跑 9 个业务工具与 leave_guidance_note，断言 FeedbackOnlyHook 输出无 JSON 外壳/堆栈/内部 ID 且区分未送达。"""
    policy = WispPolicySettings()
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)

    alice = await emp_repo.create(
        employee_id="emp-alice",
        display_name="林小满",
        auth_subject="sub-alice",
        wisp_tree_id="tree-alice",
        department="研发部",
        title="工程师",
    )
    bob = await emp_repo.create(
        employee_id="emp-bob",
        display_name="周明远",
        auth_subject="sub-bob",
        wisp_tree_id="tree-bob",
        department="研发部",
        title="负责人",
    )

    work_note_svc = WorkNoteService(note_repo, data_dir=tmp_path / "data")
    artifact_svc = ArtifactService(art_repo, data_dir=tmp_path, policy=policy)
    relay_svc = RelayService(emp_repo, relay_repo, policy=policy, artifact_service=artifact_svc)

    # 绑定成功的测试回执回调以验证 succeeded 分支。
    async def _ok_out(_relay) -> bool:
        return True

    async def _ok_rcpt(_relay, _actor) -> bool:
        return True

    relay_svc.bind_callbacks(on_outbound_relay=_ok_out, on_relay_reply_receipt=_ok_rcpt)
    guide_svc = GuidanceNoteService(guide_repo)

    class _StubFinderRunner:
        def __init__(self, backend):
            from app.agent.employee_finder import EmployeeSearchSettings

            self.backend = backend
            self.settings = EmployeeSearchSettings()

        async def run(self, **_kwargs) -> EmployeeFinderOutcome:
            return EmployeeFinderOutcome(
                employee_ids=(bob.employee_id,),
                match_reasons={bob.employee_id: "姓名匹配"},
                explanation="匹配到唯一候选。",
                submitted=True,
            )

    tools = build_foreground_wisp_tools(
        owner_employee_id=alice.employee_id,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        max_hops=3,
        employee_finder_runner=_StubFinderRunner(MySQLEmployeeSearchBackend(emp_repo, relay_repo)),  # type: ignore[arg-type]
    )
    registry = ToolRegistry(list(tools))
    session_cache = CacheScope("session")

    def _assert_clean_feedback(text: str | None) -> None:
        assert text and text.strip(), "工具反馈正文不能为空"
        stripped = text.strip()
        assert not (stripped.startswith("{") and stripped.endswith("}")), f"禁止返回 JSON 外壳：{text}"
        assert "Traceback" not in text
        assert "auth_subject" not in text
        assert "wisp_tree_id" not in text

    args_create = registry.entries["create_work_note"].arguments_model(
        relative_path="ops/release.md",
        description="每周发布窗口说明",
        content="# 发布窗口\n发布窗口固定为每周三晚间。",
        category="process",
        tags=["发布"],
        visibility="shareable",
        idempotency_key="k-1",
    )
    res1 = await registry.execute("create_work_note", args_create, hook_context=ToolHookContext())
    _assert_clean_feedback(res1.result.content.text)
    assert "已创建工作笔记" in (res1.result.content.text or "")
    note_id = str(res1.result.tool_result["note_id"])
    note_v = int(res1.result.tool_result["version"])

    res_dup = await registry.execute("create_work_note", args_create, hook_context=ToolHookContext())
    _assert_clean_feedback(res_dup.result.content.text)
    assert "未重复创建" in (res_dup.result.content.text or "")

    res_ln = await registry.execute(
        "list_work_notes",
        registry.entries["list_work_notes"].arguments_model(),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_ln.result.content.text)
    assert "ops/release.md" in (res_ln.result.content.text or "")

    res_rn = await registry.execute(
        "read_work_note",
        registry.entries["read_work_note"].arguments_model(note_id=note_id),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_rn.result.content.text)
    assert "每周三晚间" in (res_rn.result.content.text or "")

    res_edit = await registry.execute(
        "edit_work_note",
        registry.entries["edit_work_note"].arguments_model(
            note_id=note_id,
            expected_version=note_v,
            mode="replace_snippet",
            old_text="每周三晚间",
            new_text="每周四晚间",
        ),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_edit.result.content.text)
    assert "已更新工作笔记" in (res_edit.result.content.text or "")
    note_v = int(res_edit.result.tool_result["version"])

    res_sn = await registry.execute(
        "search_work_notes",
        registry.entries["search_work_notes"].arguments_model(query="每周四晚间", scope="mine"),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_sn.result.content.text)
    assert "ops/release.md" in (res_sn.result.content.text or "")

    res_mv = await registry.execute(
        "manage_work_note",
        registry.entries["manage_work_note"].arguments_model(
            note_id=note_id,
            action="move",
            expected_version=note_v,
            new_relative_path="ops/release-window.md",
        ),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_mv.result.content.text)
    assert "已移动工作笔记" in (res_mv.result.content.text or "")
    note_v = int(res_mv.result.tool_result["version"])

    args_del = registry.entries["manage_work_note"].arguments_model(
        note_id=note_id,
        action="delete",
        expected_version=note_v,
    )
    res_w1 = await registry.execute("manage_work_note", args_del, hook_context=ToolHookContext())
    _assert_clean_feedback(res_w1.result.content.text)
    assert "已删除工作笔记" in (res_w1.result.content.text or "")
    res_w2 = await registry.execute("manage_work_note", args_del, hook_context=ToolHookContext())
    _assert_clean_feedback(res_w2.result.content.text)
    assert "无需重复操作" in (res_w2.result.content.text or "")

    uploaded = await artifact_svc.upload_artifact(
        alice.employee_id,
        filename="sop.txt",
        content_bytes="第一段SOP内容".encode("utf-8"),
        mime_type="text/plain",
    )
    res_i = await registry.execute(
        "inspect_artifact",
        registry.entries["inspect_artifact"].arguments_model(artifact_id=uploaded.artifact.artifact_id),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_i.result.content.text)
    assert "严禁在跨同事协同中引用或外泄" in (res_i.result.content.text or "")

    res_i_bad = await registry.execute(
        "inspect_artifact",
        registry.entries["inspect_artifact"].arguments_model(artifact_id=str(uuid.uuid4())),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_i_bad.result.content.text)
    assert res_i_bad.result.status == "failed"

    res_f = await registry.execute(
        "find_colleague_wisp",
        registry.entries["find_colleague_wisp"].arguments_model(description="周明远"),
        hook_context=ToolHookContext(),
        session_cache=session_cache,
    )
    _assert_clean_feedback(res_f.result.content.text)
    assert bob.display_name in (res_f.result.content.text or "")
    if res_f.after_commit is not None:
        res_f.after_commit()
    colleague_rid = str(res_f.result.tool_result["result_id"])
    res_vc = await registry.execute(
        "view_colleague_candidates",
        registry.entries["view_colleague_candidates"].arguments_model(result_id=colleague_rid, page=1, page_size=5),
        hook_context=ToolHookContext(),
        session_cache=session_cache,
    )
    _assert_clean_feedback(res_vc.result.content.text)
    assert bob.display_name in (res_vc.result.content.text or "")

    res_s = await registry.execute(
        "send_wisp_message",
        registry.entries["send_wisp_message"].arguments_model(
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="请确认本周发布负责人",
        ),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_s.result.content.text)
    assert res_s.result.status == "succeeded"
    relay_id = str(res_s.result.tool_result["relay_id"])

    res_l = await registry.execute(
        "list_pending_relay",
        registry.entries["list_pending_relay"].arguments_model(),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_l.result.content.text)
    assert "本周发布负责人" in (res_l.result.content.text or "")

    res_cl = await registry.execute(
        "resolve_relay",
        registry.entries["resolve_relay"].arguments_model(relay_id=relay_id, action="close"),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_cl.result.content.text)
    res_cl2 = await registry.execute(
        "resolve_relay",
        registry.entries["resolve_relay"].arguments_model(relay_id=relay_id, action="close"),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_cl2.result.content.text)
    assert "无需重复操作" in (res_cl2.result.content.text or "")

    res_r = await registry.execute(
        "recall_my_context",
        registry.entries["recall_my_context"].arguments_model(query="肯定不存在的词zzz"),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_r.result.content.text)

    leave_reg = ToolRegistry(
        [build_leave_guidance_note_tool(owner_employee_id=alice.employee_id, guidance_service=guide_svc)]
    )
    res_g = await leave_reg.execute(
        "leave_guidance_note",
        leave_reg.entries["leave_guidance_note"].arguments_model(
            topic="核对交接名单",
            guidance_text="下次聊起发布时顺便问下交接人是否已敲定。",
        ),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_g.result.content.text)
    assert "核对交接名单" in (res_g.result.content.text or "")


_INTERNAL_SCHEMA_BLACKLIST = (
    "S_frozen",
    "Step 0",
    "Step 1a",
    "Step 1b",
    "Step 2",
    "Stage 2",
    "（4A）",
    "4A",
    "方案 A",
    "T-019",
    "T-020",
    "T-021",
    "剥洋葱",
    "服务端强校验",
    "服务端保存",
    "服务端 BFS",
    "完整幂等键",
    "受限评估视图",
    "列表元素值。",
)

_VAGUE_DOC_PHRASES = ("轻瞟", "够答调", "用默认值", "可继续或结束")

_BASELINE_CUSTOM_TOOL_SCHEMAS: dict[str, dict[str, object]] = {
    "combine_candidate_scopes": {"additionalProperties": False, "properties": {"mode": {"enum": ["intersect", "union"], "type": "string"}, "scope_ids": {"items": {"type": "string"}, "maxItems": 10, "minItems": 2, "type": "array"}}, "required": ["scope_ids", "mode"], "type": "object"},
    "consult_employee_avatar": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "question": {"maxLength": 1000, "minLength": 1, "type": "string"}}, "required": ["employee_id", "question"], "type": "object"},
    "create_work_note": {"additionalProperties": False, "properties": {"category": {"default": "fact", "enum": ["fact", "process", "knowhow", "decision", "todo", "other"], "type": "string"}, "content": {"minLength": 1, "type": "string"}, "description": {"maxLength": 500, "minLength": 1, "type": "string"}, "idempotency_key": {"anyOf": [{"maxLength": 128, "type": "string"}, {"type": "null"}], "default": None}, "relative_path": {"maxLength": 512, "minLength": 1, "type": "string"}, "tags": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "title": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}, "visibility": {"default": "private", "enum": ["private", "shareable"], "type": "string"}}, "required": ["relative_path", "description", "content"], "type": "object"},
    "edit_work_note": {"additionalProperties": False, "properties": {"category": {"anyOf": [{"enum": ["fact", "process", "knowhow", "decision", "todo", "other"], "type": "string"}, {"type": "null"}], "default": None}, "description": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}, "end_line": {"anyOf": [{"minimum": 1, "type": "integer"}, {"type": "null"}], "default": None}, "expected_version": {"minimum": 1, "type": "integer"}, "mode": {"enum": ["replace_lines", "insert_before", "insert_after", "delete_lines", "replace_snippet", "update_meta"], "type": "string"}, "new_text": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}, "note_id": {"anyOf": [{"maxLength": 36, "minLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "old_text": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}, "relative_path": {"anyOf": [{"maxLength": 512, "type": "string"}, {"type": "null"}], "default": None}, "start_line": {"anyOf": [{"minimum": 0, "type": "integer"}, {"type": "null"}], "default": None}, "tags": {"anyOf": [{"items": {"type": "string"}, "maxItems": 20, "type": "array"}, {"type": "null"}], "default": None}, "title": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["expected_version", "mode"], "type": "object"},
    "find_colleague_wisp": {"additionalProperties": False, "properties": {"description": {"maxLength": 500, "minLength": 1, "type": "string"}, "result_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["description"], "type": "object"},
    "freeze_relay_snapshot": {"additionalProperties": False, "properties": {}, "type": "object"},
    "inspect_artifact": {"additionalProperties": False, "properties": {"artifact_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "chunk_index": {"default": 1, "minimum": 1, "type": "integer"}, "max_chars": {"default": 2000, "maximum": 4000, "minimum": 200, "type": "integer"}}, "required": ["artifact_id"], "type": "object"},
    "inspect_employee_window": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "limit": {"default": 20, "maximum": 20, "minimum": 1, "type": "integer"}, "since_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "until_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["employee_id"], "type": "object"},
    "inspect_owner_artifact": {"additionalProperties": False, "properties": {"artifact_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "max_chars": {"default": 2000, "maximum": 8000, "minimum": 100, "type": "integer"}, "offset": {"default": 0, "minimum": 0, "type": "integer"}}, "required": ["artifact_id"], "type": "object"},
    "inspect_owner_work_note": {"additionalProperties": False, "properties": {"end_line": {"anyOf": [{"minimum": 1, "type": "integer"}, {"type": "null"}], "default": None}, "note_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "start_line": {"default": 1, "minimum": 1, "type": "integer"}}, "required": ["note_id"], "type": "object"},
    "leave_employee_guidance_note": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "guidance_text": {"maxLength": 1000, "minLength": 1, "type": "string"}, "idempotency_key": {"anyOf": [{"maxLength": 128, "type": "string"}, {"type": "null"}], "default": None}, "source_event_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "source_summary": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}, "topic": {"maxLength": 128, "minLength": 1, "type": "string"}, "ttl_hours": {"anyOf": [{"maximum": 720, "minimum": 1, "type": "integer"}, {"type": "null"}], "default": 168}}, "required": ["employee_id", "topic", "guidance_text"], "type": "object"},
    "leave_guidance_note": {"additionalProperties": False, "properties": {"guidance_text": {"maxLength": 1000, "minLength": 1, "type": "string"}, "idempotency_key": {"anyOf": [{"maxLength": 128, "type": "string"}, {"type": "null"}], "default": None}, "source_event_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "source_summary": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}, "topic": {"maxLength": 128, "minLength": 1, "type": "string"}, "ttl_hours": {"anyOf": [{"maximum": 720, "minimum": 1, "type": "integer"}, {"type": "null"}], "default": 168}}, "required": ["topic", "guidance_text"], "type": "object"},
    "leave_scoped_guidance_note": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "guidance_text": {"maxLength": 1000, "minLength": 1, "type": "string"}, "slot_tag": {"default": "followup", "maxLength": 32, "minLength": 1, "type": "string"}, "source_summary": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}, "topic": {"maxLength": 128, "minLength": 1, "type": "string"}, "ttl_hours": {"anyOf": [{"maximum": 720, "minimum": 1, "type": "integer"}, {"type": "null"}], "default": 168}}, "required": ["employee_id", "topic", "guidance_text"], "type": "object"},
    "list_active_guidance_notes": {"additionalProperties": False, "properties": {"limit": {"default": 20, "maximum": 50, "minimum": 1, "type": "integer"}}, "type": "object"},
    "list_departments": {"additionalProperties": False, "properties": {"scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "list_employee_artifacts_meta": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "include_withdrawn": {"default": False, "type": "boolean"}, "limit": {"default": 20, "maximum": 50, "minimum": 1, "type": "integer"}}, "required": ["employee_id"], "type": "object"},
    "list_employee_guidance_notes": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "limit": {"default": 20, "maximum": 50, "minimum": 1, "type": "integer"}}, "required": ["employee_id"], "type": "object"},
    "list_employee_guidance_queue": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "limit": {"default": 10, "maximum": 50, "minimum": 1, "type": "integer"}}, "required": ["employee_id"], "type": "object"},
    "list_owner_artifacts": {"additionalProperties": False, "properties": {"include_withdrawn": {"default": False, "type": "boolean"}, "limit": {"default": 20, "maximum": 100, "minimum": 1, "type": "integer"}}, "type": "object"},
    "list_public_artifacts": {"additionalProperties": False, "properties": {"limit": {"default": 20, "maximum": 100, "minimum": 1, "type": "integer"}, "owner_employee_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "owner_name": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "query": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "list_pending_relay": {"additionalProperties": False, "properties": {"direction": {"default": "all", "enum": ["inbound", "outbound", "all"], "type": "string"}, "limit": {"default": 20, "maximum": 100, "minimum": 1, "type": "integer"}, "status_filter": {"anyOf": [{"enum": ["pending_owner_review", "waiting_reply", "answered_direct", "answered_confirmed", "closed"], "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "list_recent_collaborators": {"additionalProperties": False, "properties": {"anchor_employee_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "limit": {"default": 20, "maximum": 100, "minimum": 1, "type": "integer"}, "scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "list_work_notes": {"additionalProperties": False, "properties": {"category": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "dir_prefix": {"anyOf": [{"maxLength": 512, "type": "string"}, {"type": "null"}], "default": None}, "limit": {"default": 30, "maximum": 100, "minimum": 1, "type": "integer"}, "tags": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "visibility": {"default": "all", "enum": ["private", "shareable", "all"], "type": "string"}}, "type": "object"},
    "manage_my_artifact": {"additionalProperties": False, "properties": {"action": {"enum": ["set_visibility", "delete"], "type": "string"}, "artifact_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "visibility": {"anyOf": [{"enum": ["private", "shareable"], "type": "string"}, {"type": "null"}], "default": None}}, "required": ["artifact_id", "action"], "type": "object"},
    "manage_work_note": {"additionalProperties": False, "properties": {"action": {"enum": ["move", "set_visibility", "delete"], "type": "string"}, "expected_version": {"minimum": 1, "type": "integer"}, "new_relative_path": {"anyOf": [{"maxLength": 512, "type": "string"}, {"type": "null"}], "default": None}, "note_id": {"anyOf": [{"maxLength": 36, "minLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "relative_path": {"anyOf": [{"maxLength": 512, "type": "string"}, {"type": "null"}], "default": None}, "visibility": {"anyOf": [{"enum": ["private", "shareable"], "type": "string"}, {"type": "null"}], "default": None}}, "required": ["action", "expected_version"], "type": "object"},
    "mine_next_frozen_event": {"additionalProperties": False, "properties": {}, "type": "object"},
    "peek_employee_work_notes": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "limit": {"default": 10, "maximum": 30, "minimum": 1, "type": "integer"}, "query": {"anyOf": [{"maxLength": 120, "type": "string"}, {"type": "null"}], "default": None}, "since_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "until_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["employee_id"], "type": "object"},
    "read_employee_artifact_chunk": {"additionalProperties": False, "properties": {"artifact_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "max_chars": {"default": 2000, "maximum": 8000, "minimum": 100, "type": "integer"}, "offset": {"default": 0, "minimum": 0, "type": "integer"}}, "required": ["employee_id", "artifact_id"], "type": "object"},
    "read_owner_relays": {"additionalProperties": False, "properties": {"direction": {"default": "all", "enum": ["all", "inbound", "outbound"], "type": "string"}, "limit": {"default": 30, "maximum": 100, "minimum": 1, "type": "integer"}, "query": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}, "since_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "status": {"anyOf": [{"maxLength": 32, "type": "string"}, {"type": "null"}], "default": None}, "until_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "read_owner_work_notes": {"additionalProperties": False, "properties": {"category": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "include_withdrawn": {"default": False, "type": "boolean"}, "limit": {"default": 30, "maximum": 100, "minimum": 1, "type": "integer"}, "query": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}, "since_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "until_iso": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "read_shareable_work_note": {"additionalProperties": False, "properties": {"end_line": {"anyOf": [{"minimum": 1, "type": "integer"}, {"type": "null"}], "default": None}, "note_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "start_line": {"default": 1, "minimum": 1, "type": "integer"}}, "required": ["note_id"], "type": "object"},
    "read_work_note": {"additionalProperties": False, "properties": {"end_line": {"anyOf": [{"minimum": 1, "type": "integer"}, {"type": "null"}], "default": None}, "note_id": {"anyOf": [{"maxLength": 36, "minLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "relative_path": {"anyOf": [{"maxLength": 512, "type": "string"}, {"type": "null"}], "default": None}, "start_line": {"default": 1, "minimum": 1, "type": "integer"}}, "type": "object"},
    "recall_my_context": {"additionalProperties": False, "properties": {"include_artifacts": {"default": True, "type": "boolean"}, "include_relays": {"default": True, "type": "boolean"}, "limit": {"default": 20, "maximum": 100, "minimum": 1, "type": "integer"}, "query": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}, "since_utc": {"anyOf": [{"format": "date-time", "type": "string"}, {"type": "null"}], "default": None}, "tags": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "until_utc": {"anyOf": [{"format": "date-time", "type": "string"}, {"type": "null"}], "default": None}, "visibility": {"default": "all", "enum": ["private", "shareable", "all"], "type": "string"}}, "type": "object"},
    "report_user_need": {"additionalProperties": False, "properties": {"category": {"default": "other", "enum": ["workflow", "automation", "integration", "data", "knowledge", "ui_ux", "other"], "type": "string"}, "desired_outcome": {"maxLength": 1000, "minLength": 1, "type": "string"}, "need_key": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}, "need_summary": {"maxLength": 300, "minLength": 1, "type": "string"}, "pain_point": {"maxLength": 1000, "minLength": 1, "type": "string"}, "request_id": {"anyOf": [{"maxLength": 128, "minLength": 1, "type": "string"}, {"type": "null"}], "default": None}, "scenario": {"maxLength": 2000, "minLength": 1, "type": "string"}, "urgency": {"default": "medium", "enum": ["low", "medium", "high"], "type": "string"}}, "required": ["need_summary", "scenario", "pain_point", "desired_outcome"], "type": "object"},
    "resolve_relay": {"additionalProperties": False, "properties": {"action": {"enum": ["reply_direct", "request_owner_review", "reply_after_confirm", "close"], "type": "string"}, "cited_artifact_ids": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "cited_note_ids": {"items": {"type": "string"}, "maxItems": 50, "type": "array"}, "expected_version": {"anyOf": [{"minimum": 1, "type": "integer"}, {"type": "null"}], "default": None}, "owner_note": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}, "relay_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "reply_summary": {"anyOf": [{"maxLength": 2000, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["relay_id", "action"], "type": "object"},
    "search_by_alias": {"additionalProperties": False, "properties": {"exact": {"default": False, "type": "boolean"}, "keyword": {"maxLength": 100, "minLength": 1, "type": "string"}, "scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["keyword"], "type": "object"},
    "search_by_department": {"additionalProperties": False, "properties": {"exact": {"default": False, "type": "boolean"}, "keyword": {"maxLength": 100, "minLength": 1, "type": "string"}, "scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["keyword"], "type": "object"},
    "search_by_name": {"additionalProperties": False, "properties": {"exact": {"default": False, "type": "boolean"}, "keyword": {"maxLength": 100, "minLength": 1, "type": "string"}, "scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["keyword"], "type": "object"},
    "search_by_title": {"additionalProperties": False, "properties": {"exact": {"default": False, "type": "boolean"}, "keyword": {"maxLength": 100, "minLength": 1, "type": "string"}, "scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["keyword"], "type": "object"},
    "search_employees": {"additionalProperties": False, "properties": {"description": {"maxLength": 500, "minLength": 1, "type": "string"}, "include_inactive": {"default": False, "type": "boolean"}, "result_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["description"], "type": "object"},
    "search_existing_events": {"additionalProperties": False, "properties": {"limit": {"default": 10, "maximum": 30, "minimum": 1, "type": "integer"}, "query": {"default": "", "maxLength": 120, "type": "string"}}, "type": "object"},
    "search_work_notes": {"additionalProperties": False, "properties": {"category": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "dir_prefix": {"anyOf": [{"maxLength": 512, "type": "string"}, {"type": "null"}], "default": None}, "limit": {"default": 20, "maximum": 50, "minimum": 1, "type": "integer"}, "owner_name": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "query": {"maxLength": 200, "minLength": 1, "type": "string"}, "scope": {"default": "mine", "enum": ["mine", "company_public"], "type": "string"}}, "required": ["query"], "type": "object"},
    "send_wisp_message": {"additionalProperties": False, "properties": {"cited_artifact_ids": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "correlation_id": {"anyOf": [{"maxLength": 36, "minLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "expected_items": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "intent": {"enum": ["ask", "notify", "handoff"], "type": "string"}, "no_reply_needed": {"anyOf": [{"type": "boolean"}, {"type": "null"}], "default": None}, "parent_relay_id": {"anyOf": [{"maxLength": 36, "minLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "summary": {"maxLength": 2000, "minLength": 1, "type": "string"}, "to_employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}}, "required": ["to_employee_id", "intent", "summary"], "type": "object"},
    "submit_closure_verdict": {"additionalProperties": False, "properties": {"decision": {"enum": ["confirmed_done", "still_open", "awaiting_closure"], "type": "string"}, "leaf_all_clear": {"type": "boolean"}, "reason": {"maxLength": 200, "minLength": 1, "type": "string"}, "root_confirmed": {"type": "boolean"}}, "required": ["decision", "root_confirmed", "leaf_all_clear", "reason"], "type": "object"},
    "submit_employee_search": {"additionalProperties": False, "properties": {"explanation": {"default": "", "maxLength": 300, "type": "string"}, "match_reasons": {"additionalProperties": {"type": "string"}, "type": "object"}, "ordered_employee_ids": {"items": {"type": "string"}, "maxItems": 200, "type": "array"}, "scope_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}}, "type": "object"},
    "submit_stage2_findings": {"$defs": {"Stage2BottleneckInput": {"additionalProperties": False, "properties": {"category": {"anyOf": [{"enum": ["passthrough", "waiting_reply", "handoff_gap", "approval_delay", "info_missing", "dependency", "dep", "process", "resource", "other"], "type": "string"}, {"type": "null"}], "default": None}, "employee_id": {"anyOf": [{"maxLength": 64, "type": "string"}, {"type": "null"}], "default": None}, "summary": {"maxLength": 300, "minLength": 1, "type": "string"}}, "required": ["summary"], "type": "object"}, "Stage2EvidenceRefInput": {"additionalProperties": False, "properties": {"artifact_id": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}, "note": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}, "summary": {"anyOf": [{"maxLength": 200, "type": "string"}, {"type": "null"}], "default": None}, "work_note_id": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}}, "type": "object"}, "Stage2ParticipantInput": {"additionalProperties": False, "properties": {"employee_id": {"maxLength": 64, "minLength": 1, "type": "string"}, "info_delta": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}, "role": {"anyOf": [{"maxLength": 128, "type": "string"}, {"type": "null"}], "default": None}, "summary": {"anyOf": [{"maxLength": 500, "type": "string"}, {"type": "null"}], "default": None}}, "required": ["employee_id"], "type": "object"}}, "additionalProperties": False, "properties": {"bottlenecks": {"items": {"$ref": "#/$defs/Stage2BottleneckInput"}, "maxItems": 100, "type": "array"}, "evidence_refs": {"items": {"$ref": "#/$defs/Stage2EvidenceRefInput"}, "maxItems": 100, "type": "array"}, "followup_guidance_ids": {"items": {"type": "string"}, "maxItems": 100, "type": "array"}, "open_questions": {"items": {"type": "string"}, "maxItems": 100, "type": "array"}, "participants": {"items": {"$ref": "#/$defs/Stage2ParticipantInput"}, "maxItems": 100, "type": "array"}, "stage2_status": {"default": "completed", "enum": ["completed", "needs_followup"], "type": "string"}, "summary": {"default": "", "maxLength": 1000, "type": "string"}}, "type": "object"},
    "submit_trace_result": {"$defs": {"RelayEdgeAttachment": {"additionalProperties": False, "properties": {"child_relay_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "edge_type": {"default": "continue", "enum": ["continue", "branch", "reply_back", "merge_join", "indirect_handoff"], "type": "string"}, "evidence_note_id": {"anyOf": [{"maxLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "parent_relay_ids": {"items": {"type": "string"}, "maxItems": 10, "minItems": 1, "type": "array"}, "reason": {"default": "", "maxLength": 200, "type": "string"}}, "required": ["child_relay_id", "parent_relay_ids"], "type": "object"}, "RelayRoleAssignment": {"additionalProperties": False, "properties": {"relay_id": {"maxLength": 36, "minLength": 36, "type": "string"}, "role_in_event": {"enum": ["root_seed", "intermediate", "leaf", "branch", "merge_join", "followup"], "type": "string"}}, "required": ["relay_id", "role_in_event"], "type": "object"}}, "additionalProperties": False, "properties": {"edge_attachments": {"items": {"$ref": "#/$defs/RelayEdgeAttachment"}, "maxItems": 20, "type": "array"}, "matched_relay_ids": {"items": {"type": "string"}, "maxItems": 20, "type": "array"}, "merge_target_event_id": {"anyOf": [{"maxLength": 36, "type": "string"}, {"type": "null"}], "default": None}, "needs_stage2": {"default": False, "type": "boolean"}, "role_assignments": {"items": {"$ref": "#/$defs/RelayRoleAssignment"}, "maxItems": 20, "type": "array"}, "stage2_focus_questions": {"items": {"type": "string"}, "maxItems": 10, "type": "array"}, "summary": {"default": "", "maxLength": 1000, "type": "string"}, "title": {"default": "", "maxLength": 200, "type": "string"}}, "type": "object"},
    "sweep_or_extend_staging_event": {"additionalProperties": False, "properties": {"event_id": {"maxLength": 36, "minLength": 36, "type": "string"}}, "required": ["event_id"], "type": "object"},
    "update_guidance_note": {"additionalProperties": False, "properties": {"note": {"maxLength": 500, "minLength": 1, "type": "string"}, "slot": {"minimum": 1, "type": "integer"}, "status": {"enum": ["in_progress", "done", "failed"], "type": "string"}}, "required": ["slot", "status", "note"], "type": "object"},
    "verify_staging_event": {"additionalProperties": False, "properties": {"event_id": {"maxLength": 36, "minLength": 36, "type": "string"}}, "required": ["event_id"], "type": "object"},
    "view_artifact_pdf": {"additionalProperties": False, "properties": {"file_id": {"minLength": 1, "pattern": "\\S", "type": "string"}, "page_number": {"anyOf": [{"exclusiveMinimum": 0, "type": "integer"}, {"type": "null"}], "default": None}}, "required": ["file_id"], "type": "object"},
    "view_colleague_candidates": {"additionalProperties": False, "properties": {"page": {"default": 1, "minimum": 1, "type": "integer"}, "page_size": {"default": 10, "maximum": 20, "minimum": 1, "type": "integer"}, "result_id": {"maxLength": 64, "minLength": 1, "type": "string"}}, "required": ["result_id"], "type": "object"},
    "view_employee_candidates": {"additionalProperties": False, "properties": {"page": {"default": 1, "minimum": 1, "type": "integer"}, "page_size": {"default": 10, "maximum": 20, "minimum": 1, "type": "integer"}, "result_id": {"maxLength": 64, "minLength": 1, "type": "string"}}, "required": ["result_id"], "type": "object"},
    "finish_task": {
        "$defs": {
            "RequestUploadUiAction": {
                "additionalProperties": False,
                "properties": {
                    "accept_types": {
                        "items": {
                            "enum": ["pdf", "image", "doc", "sheet", "text", "any"],
                            "type": "string",
                        },
                        "maxItems": 6,
                        "type": "array",
                    },
                    "hint": {"default": "", "maxLength": 160, "type": "string"},
                    "title": {"maxLength": 60, "minLength": 1, "type": "string"},
                    "type": {"const": "request_upload", "type": "string"},
                },
                "required": ["type", "title"],
                "type": "object",
            },
            "ShowArtifactUiAction": {
                "additionalProperties": False,
                "properties": {
                    "artifact_id": {"maxLength": 36, "minLength": 36, "type": "string"},
                    "focus_note": {"default": "", "maxLength": 160, "type": "string"},
                    "type": {"const": "show_artifact", "type": "string"},
                },
                "required": ["type", "artifact_id"],
                "type": "object",
            },
        },
        "additionalProperties": False,
        "properties": {
            "content": {"pattern": "\\S", "type": "string"},
            "ui_action": {
                "anyOf": [
                    {
                        "discriminator": {
                            "mapping": {
                                "request_upload": "#/$defs/RequestUploadUiAction",
                                "show_artifact": "#/$defs/ShowArtifactUiAction",
                            },
                            "propertyName": "type",
                        },
                        "oneOf": [
                            {"$ref": "#/$defs/RequestUploadUiAction"},
                            {"$ref": "#/$defs/ShowArtifactUiAction"},
                        ],
                    },
                    {"type": "null"},
                ],
                "default": None,
            },
        },
        "required": ["content"],
        "type": "object",
    },
}


def _strip_doc_meta(node: object, *, in_properties: bool = False) -> object:
    """剥除 description 与 Schema 元数据 title，同时完整保留 properties 中名为 title 的真实业务字段。"""
    if isinstance(node, dict):
        return {
            k: _strip_doc_meta(v, in_properties=(k == "properties"))
            for k, v in node.items()
            if in_properties or k not in {"description", "title"}
        }
    if isinstance(node, list):
        return [_strip_doc_meta(item, in_properties=False) for item in node]
    return node


def _assert_no_schema_titles(tool_name: str, node: object, *, in_properties: bool = False) -> None:
    if isinstance(node, dict):
        if not in_properties and "title" in node:
            raise AssertionError(f"{tool_name} 仍含自动生成的 Schema title 元数据：{node}")
        for key, value in node.items():
            _assert_no_schema_titles(tool_name, value, in_properties=(key == "properties"))
    elif isinstance(node, list):
        for item in node:
            _assert_no_schema_titles(tool_name, item, in_properties=False)


def test_all_custom_tools_align_with_agent_core_prompt_standard() -> None:
    """全量工具规范门禁：审计全部 54 个自定义工具（含 view_artifact_pdf、report_user_need 及 2 个受限评估子类共 56 个注册项）对齐 agent-core §2.5。"""
    now = datetime.now(timezone.utc)
    dummy = object()
    pool = FrozenAvatarPool(wisp_manager=dummy, employee_repo=dummy)  # type: ignore[arg-type]

    fg_tools = build_foreground_wisp_tools(
        owner_employee_id="emp-a",
        work_note_service=dummy,  # type: ignore[arg-type]
        artifact_service=dummy,  # type: ignore[arg-type]
        relay_service=dummy,  # type: ignore[arg-type]
        max_hops=3,
    )
    guidance_tool = build_update_guidance_note_tool(
        "emp-a",
        snapshot_getter=lambda: None,
        guidance_service=dummy,  # type: ignore[arg-type]
    )
    restricted_tools = build_restricted_relay_eval_tools(
        owner_employee_id="emp-a",
        relay_id=str(uuid.uuid4()),
        work_note_service=dummy,  # type: ignore[arg-type]
        artifact_service=dummy,  # type: ignore[arg-type]
        relay_service=dummy,  # type: ignore[arg-type]
    )
    frozen_tools = build_frozen_avatar_custom_tools(
        owner_employee_id="emp-a",
        work_note_service=dummy,  # type: ignore[arg-type]
        relay_repo=dummy,  # type: ignore[arg-type]
        employee_repo=dummy,  # type: ignore[arg-type]
        artifact_service=dummy,  # type: ignore[arg-type]
        guidance_service=dummy,  # type: ignore[arg-type]
        guidance_max_active=5,
    )
    bg_guidance_tools = build_background_guidance_tools(
        guidance_service=dummy,  # type: ignore[arg-type]
        guidance_max_active=5,
    )
    miner_tools = build_global_miner_tools(
        service=dummy,  # type: ignore[arg-type]
        options=RelayMinerRunOptions(),
    )
    tracer_tools = build_relay_tracer_tools(
        mode="new_event",
        cutoff_at=now,
        default_since=now - timedelta(hours=1),
        default_lookahead_hours=72,
        allowed_frozen_relay_ids=set(),
        max_trace_nodes=20,
        max_trace_depth=6,
        relay_repo=dummy,  # type: ignore[arg-type]
        work_note_service=dummy,  # type: ignore[arg-type]
        event_service=dummy,  # type: ignore[arg-type]
        decision=TraceDecision(),
    )
    closure_tools = build_closure_verifier_tools(
        run_id="r1",
        event_id=str(uuid.uuid4()),
        dry_run=True,
        avatar_pool=pool,
        artifact_service=dummy,  # type: ignore[arg-type]
        guidance_service=dummy,  # type: ignore[arg-type]
        guidance_max_active=5,
        verdict=ClosureVerdict(),
    )
    stage2_tools = build_stage2_investigator_tools(
        run_id="r1",
        event_id=str(uuid.uuid4()),
        dry_run=True,
        avatar_pool=pool,
        artifact_service=dummy,  # type: ignore[arg-type]
        guidance_service=dummy,  # type: ignore[arg-type]
        guidance_max_active=5,
        submission=Stage2Submission(),
    )

    finder_sub_tools = build_employee_finder_sub_tools(
        backend=dummy,  # type: ignore[arg-type]
        pool=EmployeeCandidatePool(("emp-a",)),
        submission=EmployeeFinderSubmission(),
        view_mode="foreground_colleague",
        include_inactive=False,
        owner_employee_id="emp-a",
    )
    assert len(finder_sub_tools) == 8

    finish_tool = build_wisp_finish_task_tool(
        owner_employee_id="emp-a",
        employee_repo=dummy,  # type: ignore[arg-type]
        artifact_service=dummy,  # type: ignore[arg-type]
        client_event_hub=None,
    )
    assert next(iter(finish_tool.definition()["function"]["parameters"]["properties"].keys())) == "content"
    assert finish_tool.read_pools == ()
    assert isinstance(finish_tool.retry_guidance, str) and finish_tool.retry_guidance.strip()

    report_user_need_tool = build_report_user_need_tool(
        owner_employee_id="emp-a",
        raw_caller_role="工程师",
        mcp_client=dummy,  # type: ignore[arg-type]
        mcp_settings=McpConchSettings(),
    )
    user_need_params_json = json.dumps(
        report_user_need_tool.definition()["function"]["parameters"],
        ensure_ascii=False,
    )
    assert '"caller_role"' not in user_need_params_json
    assert '"caller_app"' not in user_need_params_json

    all_regs = [
        *fg_tools,
        guidance_tool,
        report_user_need_tool,
        finish_tool,
        *restricted_tools,
        *frozen_tools,
        *bg_guidance_tools,
        *miner_tools,
        *tracer_tools,
        closure_tools[-1],
        *stage2_tools,
        *finder_sub_tools,
    ]
    assert len(all_regs) == 56

    # miner_tools 4 个工具必须使用 4 个独立专属参数类。
    miner_model_names = [t.arguments_model.__name__ for t in miner_tools]
    assert miner_model_names == [
        "FreezeRelaySnapshotArguments",
        "VerifyStagingEventArguments",
        "SweepOrExtendStagingEventArguments",
        "MineNextFrozenEventArguments",
    ]
    assert len(set(miner_model_names)) == 4

    # 受限评估变体必须使用专属子类承载差异化 docstring，主视图保持原类，且 JSON Schema 结构完全等价。
    fg_by_name = {t.name: t for t in fg_tools}
    res_by_name = {t.name: t for t in restricted_tools}
    assert fg_by_name["recall_my_context"].arguments_model is RecallMyContextArguments
    assert res_by_name["recall_my_context"].arguments_model is RestrictedRecallMyContextArguments
    assert fg_by_name["resolve_relay"].arguments_model is ResolveRelayArguments
    assert res_by_name["resolve_relay"].arguments_model is RestrictedResolveRelayArguments
    assert fg_by_name["recall_my_context"].description != res_by_name["recall_my_context"].description
    assert fg_by_name["resolve_relay"].description != res_by_name["resolve_relay"].description
    assert _strip_doc_meta(fg_by_name["recall_my_context"].definition()["function"]["parameters"]) == _strip_doc_meta(
        res_by_name["recall_my_context"].definition()["function"]["parameters"]
    )
    assert _strip_doc_meta(fg_by_name["resolve_relay"].definition()["function"]["parameters"]) == _strip_doc_meta(
        res_by_name["resolve_relay"].definition()["function"]["parameters"]
    )

    # 剥除元数据不得误删名为 title 的真实业务字段；submit_trace_result 须具备 R1 自定义 parser 与 reason 非 null 约束。
    tracer_submit = {t.name: t for t in tracer_tools}["submit_trace_result"]
    assert tracer_submit.parser is not None
    t_defs = tracer_submit.definition()["function"]["parameters"]["$defs"]
    edge_reason_desc = t_defs["RelayEdgeAttachment"]["properties"]["reason"]["description"]
    assert "不支持 null" in edge_reason_desc and "省略或 null" not in edge_reason_desc
    stripped_tracer = _strip_doc_meta(tracer_submit.definition()["function"]["parameters"])
    assert stripped_tracer["properties"]["title"] == {"default": "", "maxLength": 200, "type": "string"}  # type: ignore[index]

    # 受限 recall 必须指向 resolve_relay(action=...)，不得虚构独立 reply_direct 工具。
    assert 'resolve_relay(action="reply_direct")' in res_by_name["recall_my_context"].description
    assert 'resolve_relay(action="request_owner_review")' in res_by_name["recall_my_context"].description

    # 单例 CachePool 身份校验与读写权限分离（T-026）。
    s2_by_name = {t.name: t for t in stage2_tools}
    assert fg_by_name["find_colleague_wisp"].read_pools == (FOREGROUND_EMPLOYEE_CACHE_POOL,)
    assert fg_by_name["find_colleague_wisp"].write_pools == (FOREGROUND_EMPLOYEE_CACHE_POOL,)
    assert fg_by_name["view_colleague_candidates"].read_pools == (FOREGROUND_EMPLOYEE_CACHE_POOL,)
    assert fg_by_name["view_colleague_candidates"].write_pools == ()
    assert s2_by_name["search_employees"].read_pools == (BACKSTAGE_EMPLOYEE_CACHE_POOL,)
    assert s2_by_name["search_employees"].write_pools == (BACKSTAGE_EMPLOYEE_CACHE_POOL,)
    assert s2_by_name["view_employee_candidates"].read_pools == (BACKSTAGE_EMPLOYEE_CACHE_POOL,)
    assert s2_by_name["view_employee_candidates"].write_pools == ()

    # submit_employee_search 必须具备自定义 R1 parser、dict additionalProperties 描述与非空 str 约束。
    finder_submit = {t.name: t for t in finder_sub_tools}["submit_employee_search"]
    assert finder_submit.parser is not None
    fs_props = finder_submit.definition()["function"]["parameters"]["properties"]
    assert str(fs_props["match_reasons"]["additionalProperties"].get("description") or "").strip()
    assert "不支持 null" in fs_props["explanation"]["description"]
    assert "省略或 null" not in fs_props["explanation"]["description"]

    # 自定义 parser 与受控枚举（含 dep 兼容）不得丢失。
    closure_submit = closure_tools[-1]
    stage2_submit = stage2_tools[-1]
    assert closure_submit.parser is not None
    assert stage2_submit.parser is not None
    s2_defs = stage2_submit.definition()["function"]["parameters"]["$defs"]
    cat_schema = s2_defs["Stage2BottleneckInput"]["properties"]["category"]
    cat_enum = next(b["enum"] for b in cat_schema["anyOf"] if "enum" in b)
    assert set(cat_enum) == {
        "passthrough",
        "waiting_reply",
        "handoff_gap",
        "approval_delay",
        "info_missing",
        "dependency",
        "dep",
        "process",
        "resource",
        "other",
    }

    # 非 nullable 字符串字段不得误标支持 null；演练占位标识不得被指示填入 UUID 列表。
    for non_null_tool, field_name in (
        (tracer_submit, "title"),
        (tracer_submit, "summary"),
        ({t.name: t for t in tracer_tools}["search_existing_events"], "query"),
        (stage2_submit, "summary"),
    ):
        fdesc = non_null_tool.definition()["function"]["parameters"]["properties"][field_name]["description"]
        assert "不支持 null" in fdesc, f"{non_null_tool.name}.{field_name} 须明确不支持 null"
        assert "省略或 null" not in fdesc, f"{non_null_tool.name}.{field_name} 不得误称支持 null"
    leave_scoped_tool = {t.name: t for t in stage2_tools}["leave_scoped_guidance_note"]
    assert "切勿将演练占位标识填入 UUID 参数" in leave_scoped_tool.description
    assert "可把 ID 填入 followup_guidance_ids" not in leave_scoped_tool.description

    # REWORK #2：权限感知、真实续读提示、默认角色分配、证据来源、更新时间与小段续读指引。
    frozen_by_name = {t.name: t for t in frozen_tools}
    assert "具备写权限且可用工具包含 leave_guidance_note" in frozen_by_name["list_active_guidance_notes"].description
    assert "纯只读场景" in frozen_by_name["list_active_guidance_notes"].description
    inspect_owner_defn = frozen_by_name["inspect_owner_artifact"].definition()
    assert "下次请传 offset=" in json.dumps(inspect_owner_defn, ensure_ascii=False)
    assert "next_offset" not in json.dumps(inspect_owner_defn, ensure_ascii=False)

    role_assign_desc = tracer_submit.definition()["function"]["parameters"]["properties"]["role_assignments"]["description"]
    for kw in ("root_seed", "leaf", "followup", "merge_join"):
        assert kw in role_assign_desc, f"role_assignments 缺少默认角色说明：{kw}"

    ev_props = s2_defs["Stage2EvidenceRefInput"]["properties"]
    for ev_key, src_kw in (("work_note_id", "员工分身答复"), ("artifact_id", "list_employee_artifacts_meta")):
        ev_desc = ev_props[ev_key]["description"]
        assert src_kw in ev_desc and "省略或 null" in ev_desc and "无真实 ID 则不填" in ev_desc

    recall_props = fg_by_name["recall_my_context"].definition()["function"]["parameters"]["properties"]
    assert "更新时间" in recall_props["since_utc"]["description"]
    assert "更新时间" in recall_props["until_utc"]["description"]

    inspect_fg_defn = fg_by_name["inspect_artifact"].definition()
    inspect_desc = inspect_fg_defn["function"]["description"]
    inspect_max_chars_desc = inspect_fg_defn["function"]["parameters"]["properties"]["max_chars"]["description"]
    assert "默认单段 2000 字" in inspect_desc
    assert "按需传较小 max_chars" in inspect_desc
    assert "非文本仅首段元信息" in inspect_desc
    assert "view_artifact_pdf" in inspect_desc
    assert "保持同一 max_chars" in inspect_fg_defn["function"]["parameters"]["properties"]["chunk_index"]["description"]
    assert "400~500" not in inspect_max_chars_desc and "400 或 500" not in inspect_desc
    assert "400~500" not in inspect_desc and "400 或 500" not in inspect_max_chars_desc

    # REWORK #2：严禁向工具描述与 Schema 混入实现术语。
    _impl_terms = ("落库", "持久化", "入参校验")

    unique_names: set[str] = set()
    for tool in all_regs:
        if tool.name == "view_artifact_pdf":
            # view_artifact_pdf 封装 agent-core 原生 PDFViewer 注册项，通过 enrich_registered_tool 压缩 Schema 元数据并定制宿主描述。
            assert isinstance(tool, SchemaEnrichedRegisteredTool), "view_artifact_pdf 须经 enrich_registered_tool 包装"
        else:
            assert not isinstance(tool, SchemaEnrichedRegisteredTool), f"{tool.name} 不应依赖 enrich_registered_tool"
            doc = tool.arguments_model.__doc__ or ""
            assert doc.strip(), f"{tool.name} 参数类缺少 docstring"
            expected_desc = inspect.cleandoc(doc)
            assert tool.description == expected_desc, f"{tool.name} 描述未与参数类 docstring 保持一致"
        assert tool.description.startswith("当你需要"), f"{tool.name} 描述须以“当你需要”开头"
        assert "使用这个工具" in tool.description, f"{tool.name} 描述须包含“使用这个工具”"

        defn = tool.definition()
        _assert_definitions_clean([defn])
        params = defn["function"]["parameters"]
        check_descriptions(params)
        assert "description" not in params, f"{tool.name} parameters 不应重复复制顶层 description"
        _assert_no_schema_titles(tool.name, params)
        assert params.get("additionalProperties") is False, f"{tool.name} 必须声明 extra='forbid'"
        for def_name, def_schema in (params.get("$defs") or {}).items():
            assert str(def_schema.get("description") or "").strip(), f"{tool.name}.$defs.{def_name} 缺少 description"

        assert tool.name in _BASELINE_CUSTOM_TOOL_SCHEMAS, f"未登记的工具名：{tool.name}"
        assert _strip_doc_meta(params) == _BASELINE_CUSTOM_TOOL_SCHEMAS[tool.name], (
            f"{tool.name} 递归 JSON Schema 结构与基线不一致"
        )

        full_text = json.dumps(defn, ensure_ascii=False)
        for bad in _INTERNAL_SCHEMA_BLACKLIST:
            assert bad not in tool.description, f"{tool.name} 描述含禁词：{bad}"
            assert bad not in full_text, f"{tool.name} Schema 含禁词：{bad}"
        for impl in _impl_terms:
            assert impl not in tool.description, f"{tool.name} 描述含实现术语：{impl}"
            assert impl not in full_text, f"{tool.name} Schema 含实现术语：{impl}"
        for vague in _VAGUE_DOC_PHRASES:
            assert vague not in tool.description, f"{tool.name} 描述含含混表达：{vague}"
            assert vague not in full_text, f"{tool.name} Schema 含含混表达：{vague}"
        unique_names.add(tool.name)

    assert unique_names == set(_BASELINE_CUSTOM_TOOL_SCHEMAS.keys())
    assert len(unique_names) == 54


@pytest.mark.asyncio
async def test_schema_rework_null_dryrun_parent_chain_and_r1_regressions(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 错例回归：非空 str 拒 null（含触发 R1 撤销）、演练占位拒 UUID 且自动合并真 ID、单传 parent_relay_id 继承链路。"""
    now = datetime.now(timezone.utc)
    policy = WispPolicySettings()
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    work_note_svc = WorkNoteService(note_repo, data_dir=tmp_path / "data")
    artifact_svc = ArtifactService(art_repo, data_dir=tmp_path, policy=policy)
    relay_svc = RelayService(emp_repo, relay_repo, policy=policy, artifact_service=artifact_svc)
    guide_svc = GuidanceNoteService(guide_repo)

    async def _ok_out(_relay) -> bool:
        return True

    relay_svc.bind_callbacks(on_outbound_relay=_ok_out)

    alice = await emp_repo.create(employee_id="emp-rw-a", display_name="Alice", auth_subject="sub-rw-a", wisp_tree_id="tree-rw-a")
    bob = await emp_repo.create(employee_id="emp-rw-b", display_name="Bob", auth_subject="sub-rw-b", wisp_tree_id="tree-rw-b")

    # 1. submit_trace_result: title/summary/edge.reason=null 报 string_type 且触发 R1 撤销；传 "" 通过。
    trace_decision = TraceDecision()
    tracer_reg = ToolRegistry(
        build_relay_tracer_tools(
            mode="sweep",
            cutoff_at=now,
            default_since=now - timedelta(hours=1),
            default_lookahead_hours=72,
            allowed_frozen_relay_ids=set(),
            max_trace_nodes=20,
            max_trace_depth=6,
            relay_repo=relay_repo,
            work_note_service=work_note_svc,
            event_service=object(),  # type: ignore[arg-type]
            decision=trace_decision,
        )
    )
    ws = WorkspacePayload(
        task_constraints={"task": "schema-test", "supplements": {}},  # type: ignore[arg-type]
        known_information={},
        explored_directions={},
        remaining_directions={},
    )
    parsed_ok, _ = tracer_reg.prepare("submit_trace_result", '{"title": "", "summary": ""}', ws)
    assert parsed_ok.title == "" and parsed_ok.summary == ""
    ok_trace = await tracer_reg.execute("submit_trace_result", parsed_ok, hook_context=ToolHookContext())
    assert ok_trace.result.status == "succeeded" and trace_decision.submitted is True

    bad_edge_payload = json.dumps(
        {
            "edge_attachments": [
                {
                    "child_relay_id": str(uuid.uuid4()),
                    "parent_relay_ids": [str(uuid.uuid4())],
                    "reason": None,
                }
            ]
        }
    )
    for bad_payload in ('{"title": null}', '{"summary": null}', bad_edge_payload):
        with pytest.raises(ModelActionRejected) as exc_info:
            tracer_reg.prepare("submit_trace_result", bad_payload, ws)
        assert "string_type" in str(exc_info.value) or "字符串" in str(exc_info.value)
        assert trace_decision.submitted is False
        # 重新提交合规空结果以便下一组校验确实能撤销既有成功态
        re_ok = await tracer_reg.execute("submit_trace_result", parsed_ok, hook_context=ToolHookContext())
        assert re_ok.result.status == "succeeded" and trace_decision.submitted is True

    # 2. submit_stage2_findings: 先合规提交，再传 summary=null 触发 R1 撤销；拒 dry-run-followup；省略仍自动合并真 UUID。
    real_gid = str(uuid.uuid4())
    submission = Stage2Submission(guidance_ids_created=[real_gid])
    dummy_pool = FrozenAvatarPool(wisp_manager=object(), employee_repo=emp_repo)  # type: ignore[arg-type]
    s2_reg = ToolRegistry(
        build_stage2_investigator_tools(
            run_id="rw-run",
            event_id=str(uuid.uuid4()),
            dry_run=True,
            avatar_pool=dummy_pool,
            artifact_service=artifact_svc,
            guidance_service=guide_svc,
            guidance_max_active=5,
            submission=submission,
        )
    )
    ok_args, _ = s2_reg.prepare("submit_stage2_findings", '{"summary": "首版脱敏"}', ws)
    res_ok = await s2_reg.execute("submit_stage2_findings", ok_args, hook_context=ToolHookContext())
    assert res_ok.result.status == "succeeded"
    assert submission.submitted is True
    assert submission.findings["followup_guidance_ids"] == [real_gid]

    with pytest.raises(ModelActionRejected):
        s2_reg.prepare("submit_stage2_findings", '{"summary": null}', ws)
    assert submission.submitted is False
    assert submission.findings == {}
    assert submission.summary == ""

    # 再次合法提交时省略 followup_guidance_ids，仍保留自动合并的真实 UUID；传 dry-run-followup 则被拒。
    re_args, _ = s2_reg.prepare("submit_stage2_findings", '{}', ws)
    res_re = await s2_reg.execute("submit_stage2_findings", re_args, hook_context=ToolHookContext())
    assert res_re.result.status == "succeeded"
    assert submission.findings["followup_guidance_ids"] == [real_gid]

    bad_gid_args, _ = s2_reg.prepare("submit_stage2_findings", '{"followup_guidance_ids": ["dry-run-followup"]}', ws)
    res_bad_gid = await s2_reg.execute("submit_stage2_findings", bad_gid_args, hook_context=ToolHookContext())
    assert res_bad_gid.result.status == "failed"
    assert submission.submitted is False

    # 3. send_wisp_message: 仅传 parent_relay_id 不传 correlation_id 可合法续聊并继承父链路。
    fg_reg = ToolRegistry(
        build_foreground_wisp_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=work_note_svc,
            artifact_service=artifact_svc,
            relay_service=relay_svc,
            max_hops=3,
        )
    )
    first_args = fg_reg.entries["send_wisp_message"].arguments_model(
        to_employee_id=bob.employee_id,
        intent="ask",
        summary="确认交付窗口",
    )
    first_res = await fg_reg.execute("send_wisp_message", first_args, hook_context=ToolHookContext())
    assert first_res.result.status == "succeeded"
    parent_rid = first_res.result.tool_result["relay_id"]
    parent_corr = first_res.result.tool_result["correlation_id"]

    followup_args = fg_reg.entries["send_wisp_message"].arguments_model(
        to_employee_id=bob.employee_id,
        intent="ask",
        summary="补充追问确认负责人",
        parent_relay_id=parent_rid,
    )
    followup_res = await fg_reg.execute("send_wisp_message", followup_args, hook_context=ToolHookContext())
    assert followup_res.result.status == "succeeded"
    assert followup_res.result.tool_result["correlation_id"] == parent_corr


@pytest.mark.asyncio
async def test_default_131072_window_reads_6000_char_default_chunks_and_500_char_multichunk(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-025 显式 131072 窗口回归：6000 字中文 check.txt 省略 max_chars 连读 3 段全读收口，且 max_chars=500 连读 4 段收口。"""
    from tests.test_agent_runtime_e2e import _build_env

    env = _build_env(isolated_mysql, tmp_path, context_window_tokens=131072, max_completion_tokens=8192)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        assert manager._runtime is not None
        assert manager._runtime._engine_options["settings"].context_window_tokens == 131072

        emp = await env["emp_repo"].create(
            employee_id="emp-128k",
            display_name="长窗测试员",
            auth_subject="sub-128k",
            wisp_tree_id="tree-128k",
            department="研发部",
            title="工程师",
        )
        # 构造 6000 字中文长文，每 500 字带唯一标记以便逐段精确核验。
        blocks = [f"第{idx:02d}段采购申请核对纪要：" + ("交付数量已转财务复核。" * 45) for idx in range(1, 13)]
        sample_text = "".join(b[:500] for b in blocks)
        assert len(sample_text) == 6000
        uploaded = await env["artifact_svc"].upload_artifact(
            emp.employee_id,
            filename="check.txt",
            content_bytes=sample_text.encode("utf-8"),
            mime_type="text/plain",
        )

        # 子场景 A：省略 max_chars（走默认 2000），连续读取 chunk_index=1, 2, 3（3 段全读）后 finish_task 收口。
        for ci in (1, 2, 3):
            chat.enqueue(
                make_tool_call_completion(
                    "inspect_artifact",
                    {"artifact_id": uploaded.artifact.artifact_id, "chunk_index": ci},
                )
            )
        chat.enqueue(make_finish_completion("已完成 6000 字三段全读。"))
        task_a = await manager.submit_user_message(emp, message="请完整查看附件。")
        result_a = await task_a.result()
        assert "已完成 6000 字三段全读。" in (result_a.answer or "")
        assert manager._runtime._engines
        assert all(
            eng.settings.context_window_tokens == 131072
            for eng in manager._runtime._engines.values()
        )
        assert len(chat.calls) == 4
        for ci in (1, 2, 3):
            tool_texts = "\n".join(
                str(m.get("content") or "") for m in chat.calls[ci]["messages"] if m.get("role") == "tool"
            )
            start = (ci - 1) * 2000
            assert f"第 {ci} / 3 段" in tool_texts
            assert sample_text[start : start + 2000] in tool_texts

        # 子场景 B：显式 max_chars=500 连续读取 4 段（>3 段）后 finish_task 收口。
        call_offset = len(chat.calls)
        for ci in (1, 2, 3, 4):
            chat.enqueue(
                make_tool_call_completion(
                    "inspect_artifact",
                    {"artifact_id": uploaded.artifact.artifact_id, "chunk_index": ci, "max_chars": 500},
                )
            )
        chat.enqueue(make_finish_completion("已完成四段 500 字续读。"))
        task_b = await manager.submit_user_message(emp, message="请按 500 字分段查看前四段。")
        result_b = await task_b.result()
        assert "已完成四段 500 字续读。" in (result_b.answer or "")
        assert len(chat.calls) == call_offset + 5
        for ci in (1, 2, 3, 4):
            tool_texts = "\n".join(
                str(m.get("content") or "")
                for m in chat.calls[call_offset + ci]["messages"]
                if m.get("role") == "tool"
            )
            start = (ci - 1) * 500
            assert f"第 {ci} / 12 段" in tool_texts
            assert sample_text[start : start + 500] in tool_texts
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_main_view_budget_compaction_and_inspect_artifact_headroom(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-025/T-038 v2/T-050/T-054 显式 40960 紧凑窗口回归（升级为 29 工具含 6 新笔记工具后实测 fixed_tokens=25406，原 25 工具≈22799，净增 +2607；40960/8192 下 traj_budget=4437；生产默认仍为 1M/16000）：确认 RuntimeSettings 生效非死配置，且 1000 字 check.txt 首段读取与收口通过。"""
    from tests.test_agent_runtime_e2e import _build_env

    env = _build_env(isolated_mysql, tmp_path, context_window_tokens=40960, max_completion_tokens=8192)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        assert manager._runtime is not None
        assert manager._runtime._engine_options["settings"].context_window_tokens == 40960

        emp = await env["emp_repo"].create(
            employee_id="emp-bgt",
            display_name="预算测试员",
            auth_subject="sub-bgt",
            wisp_tree_id="tree-bgt",
            department="研发部",
            title="工程师",
        )
        sample_text = ("采购申请已转财务，待复核交付数量。" * 200)[:1000]
        uploaded = await env["artifact_svc"].upload_artifact(
            emp.employee_id,
            filename="check.txt",
            content_bytes=sample_text.encode("utf-8"),
            mime_type="text/plain",
        )

        chat.enqueue(
            make_tool_call_completion(
                "inspect_artifact",
                {"artifact_id": uploaded.artifact.artifact_id},
            )
        )
        chat.enqueue(make_finish_completion("已查看 check.txt 内容要点。"))
        task = await manager.submit_user_message(emp, message="请查看附件。")
        result = await task.result()
        assert "check.txt" in (result.answer or "")
        assert manager._runtime._engines
        assert all(
            eng.settings.context_window_tokens == 40960
            for eng in manager._runtime._engines.values()
        )

        # 验证实际发往模型的 30 工具（Forge 关闭默认：含 6 新笔记工具、manage_my_artifact、view_artifact_pdf 与 2 原子 WispFinishTaskTool）预算与精简元数据。
        sent_tools = chat.calls[0]["tools"]
        sent_sys = chat.calls[0]["messages"][0]
        assert sent_tools is not None and len(sent_tools) == 30
        assert "view_artifact_pdf" in {d["function"]["name"] for d in sent_tools}
        counter = local_token_counter()
        fixed_tokens = await counter([sent_sys], sent_tools, {})
        _ws_budget, traj_budget = budget(40960, 8192, 1024, fixed_tokens)
        assert fixed_tokens < 26500, f"主视图 30 工具 fixed={fixed_tokens} 超出预留上限"
        assert traj_budget > 3500, f"轨迹预算 traj={traj_budget} 不足"
        for defn in sent_tools:
            if defn["function"]["name"] != "read_inbox_messages":
                assert "description" not in defn["function"]["parameters"]
                _assert_no_schema_titles(defn["function"]["name"], defn["function"]["parameters"])
    finally:
        await manager.close()

    # Forge 开启态（32 工具：额外纳入 artisan_conch 与 report_user_need）紧凑窗口预算与精简元数据校验。
    base = load_settings()
    forge_settings = Settings(
        app=AppSettings(
            data_dir=tmp_path / "forge_data",
            auth_secret_key="forge-budget-secret-key-32-chars",
        ),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(
            storage_dir=tmp_path / "forge_hm",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        ),
        llm=LLMSettings(context_window_tokens=40960, max_completion_tokens=8192),
        mcp_conch=McpConchSettings(
            enabled=True,
            base_url="http://127.0.0.1:19899/artisan-engine/forge",
        ),
    )
    forge_emp_repo = EmployeeRepository(isolated_mysql)
    forge_art_repo = ArtifactRepository(isolated_mysql)
    forge_note_repo = WorkNoteRepository(isolated_mysql)
    forge_relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    forge_guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    forge_art_svc = ArtifactService(forge_art_repo, data_dir=forge_settings.app.data_dir, policy=forge_settings.wisp)
    forge_note_svc = WorkNoteService(forge_note_repo, data_dir=forge_settings.app.data_dir, artifact_service=forge_art_svc)
    forge_relay_svc = RelayService(forge_emp_repo, forge_relay_repo, policy=forge_settings.wisp, artifact_service=forge_art_svc)
    forge_guide_svc = GuidanceNoteService(forge_guide_repo)
    forge_chat = FakeChatProvider()
    forge_mgr = WispAgentManager(
        settings=forge_settings,
        mysql=isolated_mysql,
        employee_repo=forge_emp_repo,
        relay_repo=forge_relay_repo,
        work_note_service=forge_note_svc,
        artifact_service=forge_art_svc,
        relay_service=forge_relay_svc,
        guidance_service=forge_guide_svc,
        chat_provider=forge_chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    forge_mgr.start()
    try:
        emp_forge = await forge_emp_repo.create(
            employee_id="emp-bgt-forge",
            display_name="工坊预算测试员",
            auth_subject="sub-bgt-forge",
            wisp_tree_id="tree-bgt-forge",
            department="研发部",
            title="工程师",
        )
        forge_chat.enqueue(make_finish_completion("开启工坊紧凑窗口收口完成。"))
        task_forge = await forge_mgr.submit_user_message(emp_forge, message="检查工坊模式预算。")
        await task_forge.result()

        forge_tools = forge_chat.calls[0]["tools"]
        forge_sys = forge_chat.calls[0]["messages"][0]
        assert forge_tools is not None and len(forge_tools) == 32
        forge_names = {d["function"]["name"] for d in forge_tools}
        assert {"view_artifact_pdf", "artisan_conch", "report_user_need"} <= forge_names
        _assert_definitions_clean(forge_tools)
        counter = local_token_counter()
        forge_fixed = await counter([forge_sys], forge_tools, {})
        _forge_ws, forge_traj = budget(40960, 8192, 1024, forge_fixed)
        assert forge_fixed < 28500, f"主视图 32 工具（含 Forge）fixed={forge_fixed} 超出预留上限"
        assert forge_traj > 2500, f"主视图 32 工具（含 Forge）轨迹预算 traj={forge_traj} 不足"
        for defn in forge_tools:
            if defn["function"]["name"] != "read_inbox_messages":
                assert "description" not in defn["function"]["parameters"]
                _assert_no_schema_titles(defn["function"]["name"], defn["function"]["parameters"])
    finally:
        await forge_mgr.close()


@pytest.mark.asyncio
async def test_inspect_artifact_2000_char_long_chinese_via_explicit_small_chunks(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-025/T-038 v2/T-050/T-054 显式 40960 紧凑窗口回归（升级为 29 工具含 6 新笔记工具后实测 fixed_tokens=25406，原 25 工具≈22799，净增 +2607；生产默认仍为 1M/16000）：保持默认 max_chars=2000 不变时，2000 字中文长文显式传 max_chars=400 分段读取并收口。"""
    from tests.test_agent_runtime_e2e import _build_env

    env = _build_env(isolated_mysql, tmp_path, context_window_tokens=40960, max_completion_tokens=8192)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        assert manager._runtime is not None
        assert manager._runtime._engine_options["settings"].context_window_tokens == 40960

        emp = await env["emp_repo"].create(
            employee_id="emp-chunk",
            display_name="分段测试员",
            auth_subject="sub-chunk",
            wisp_tree_id="tree-chunk",
            department="研发部",
            title="工程师",
        )
        sample_text = ("采购申请已转财务，待复核交付数量。" * 200)[:2000]
        uploaded = await env["artifact_svc"].upload_artifact(
            emp.employee_id,
            filename="check.txt",
            content_bytes=sample_text.encode("utf-8"),
            mime_type="text/plain",
        )

        chat.enqueue(
            make_tool_call_completion(
                "inspect_artifact",
                {"artifact_id": uploaded.artifact.artifact_id, "chunk_index": 1, "max_chars": 400},
            )
        )
        chat.enqueue(
            make_tool_call_completion(
                "inspect_artifact",
                {"artifact_id": uploaded.artifact.artifact_id, "chunk_index": 2, "max_chars": 400},
            )
        )
        chat.enqueue(make_finish_completion("已分段读取 check.txt 要点。"))

        task = await manager.submit_user_message(emp, message="请查看附件。")
        result = await task.result()
        assert "已分段读取 check.txt 要点。" in (result.answer or "")
        assert manager._runtime._engines
        assert all(
            eng.settings.context_window_tokens == 40960
            for eng in manager._runtime._engines.values()
        )
        assert len(chat.calls) == 3

        # 确认第 2、3 次模型调用确实收到了包含真实摘录与对应段号的工具回执。
        call2_tool_texts = "\n".join(
            str(m.get("content") or "") for m in chat.calls[1]["messages"] if m.get("role") == "tool"
        )
        call3_tool_texts = "\n".join(
            str(m.get("content") or "") for m in chat.calls[2]["messages"] if m.get("role") == "tool"
        )
        assert "第 1 / 5 段" in call2_tool_texts
        assert sample_text[:400] in call2_tool_texts
        assert "第 2 / 5 段" in call3_tool_texts
        assert sample_text[400:800] in call3_tool_texts
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_default_1m_window_and_16k_completion_budget(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """T-031 默认 1M（1_000_000）窗口与 16000 输出上限回归：确认透传至 AgentRuntime 与实际请求 generation。"""
    from tests.test_agent_runtime_e2e import _build_env

    env = _build_env(isolated_mysql, tmp_path)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        assert manager._runtime is not None
        rt_settings = manager._runtime._engine_options["settings"]
        assert rt_settings.context_window_tokens == 1_000_000
        assert rt_settings.generation.max_completion_tokens == 16000

        emp = await env["emp_repo"].create(
            employee_id="emp-1m",
            display_name="百万窗测试员",
            auth_subject="sub-1m",
            wisp_tree_id="tree-1m",
            department="研发部",
            title="工程师",
        )
        chat.enqueue(make_finish_completion("1M 默认窗口运行正常。"))
        task = await manager.submit_user_message(emp, message="检查默认窗口配置。")
        res = await task.result()
        assert "1M 默认窗口运行正常。" in (res.answer or "")
        assert manager._runtime._engines
        assert all(
            eng.settings.context_window_tokens == 1_000_000
            and eng.settings.generation.max_completion_tokens == 16000
            for eng in manager._runtime._engines.values()
        )
        gen = chat.calls[0]["generation"]
        assert gen is not None
        assert gen.max_completion_tokens == 16000
        assert gen.enable_thinking is False
        assert gen.reasoning_effort == "low"

        sent_sys = chat.calls[0]["messages"][0]
        sent_tools = chat.calls[0]["tools"]
        counter = local_token_counter()
        fixed_tokens = await counter([sent_sys], sent_tools, {})
        ws_budget, traj_budget = budget(1_000_000, 16000, 1024, fixed_tokens)
        assert ws_budget > 200_000
        assert traj_budget > 600_000
    finally:
        await manager.close()
