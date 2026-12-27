"""全量工具 JSON Schema 递归审计（含实际发给 provider 的三种视图与数组 items）及 FeedbackOnlyHook 测试。"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest
from agent_core import ToolRegistry
from agent_core.agent import FinishTask, build_builtin_registrations
from agent_core.core.tool.hooks import ToolHookContext
from agent_core.hy_memory import HyMemoryConfig, HyMemoryEngine, build_hy_memory_tools
from agent_core.inbox import build_read_inbox_messages_tool

from app.agent.runtime import WispAgentManager
from app.config import Settings, load_settings
from app.config.app import AppSettings
from app.config.llm import LLMSettings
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
from app.tool import (
    build_foreground_wisp_tools,
    build_leave_guidance_note_tool,
    build_restricted_relay_eval_tools,
    enrich_registered_tool,
    validate_tool_definitions,
)
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
)

_FORBIDDEN_FIELDS = {"owner_employee_id", "wisp_tree_id", "auth_subject"}
_FORBIDDEN_TOOLS = {"search_memory", "view_memory_query", "create_reminder", "list_reminders", "delete_reminder"}


def _assert_definitions_clean(definitions: list[dict]) -> None:
    validate_tool_definitions(definitions)
    names = [d["function"]["name"] for d in definitions]
    assert len(names) == len(set(names)), f"存在重复工具名：{names}"
    assert not (set(names) & _FORBIDDEN_TOOLS), f"存在禁用的内置工具：{set(names) & _FORBIDDEN_TOOLS}"
    for defn in definitions:
        raw_json = json.dumps(defn["function"]["parameters"], ensure_ascii=False)
        for bad in _FORBIDDEN_FIELDS:
            assert f'"{bad}"' not in raw_json, f"{defn['function']['name']} Schema 泄露禁用字段 {bad}"


def test_all_foreground_and_reserved_tool_schemas(tmp_path: Path) -> None:
    """静态验证富化后 8 个 Wisp 业务工具 + 8 hy-memory + 3 workspace + finish_task + read_inbox_messages + leave_guidance_note。"""
    dummy_db = object()
    policy = WispPolicySettings()
    emp_repo = EmployeeRepository(dummy_db)  # type: ignore[arg-type]
    art_repo = ArtifactRepository(dummy_db)  # type: ignore[arg-type]
    note_repo = WorkNoteRepository(dummy_db)  # type: ignore[arg-type]
    relay_repo = RelayRepository(dummy_db)  # type: ignore[arg-type]
    guide_repo = GuidanceNoteRepository(dummy_db)  # type: ignore[arg-type]

    work_note_service = WorkNoteService(note_repo)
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
    assert len(wisp_tools) == 8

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
    _assert_definitions_clean([t.definition() for t in restricted_tools])

    leave_tool = build_leave_guidance_note_tool(owner_employee_id="emp-a", guidance_service=guidance_service)
    assert "leave_guidance_note" not in {t.name for t in full_bundle}
    _assert_definitions_clean([leave_tool.definition()])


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
    work_note_svc = WorkNoteService(note_repo)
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

        # 视图 1：主个人 Wisp（21 个函数）
        chat.enqueue(make_finish_completion("主视图完成"))
        t1 = await manager.submit_user_message(alice, message="你好")
        await t1.result()
        main_tools = chat.calls[-1]["tools"]
        assert main_tools is not None and len(main_tools) == 21
        assert "read_inbox_messages" in {t["function"]["name"] for t in main_tools}
        _assert_definitions_clean(main_tools)

        # 视图 2：方案 A 受限评估（仅 3 个函数，显式禁用 read_inbox_messages）
        chat.enqueue(make_finish_completion("受限视图完成"))
        await manager.evaluate_inbound_relay_restricted(bob, relay)
        restricted_tools = chat.calls[-1]["tools"]
        assert restricted_tools is not None
        restricted_names = {t["function"]["name"] for t in restricted_tools}
        assert restricted_names == {"recall_my_context", "resolve_relay", "finish_task"}
        assert "read_inbox_messages" not in restricted_names
        _assert_definitions_clean(restricted_tools)

        # 视图 3：冻结分身（仅 5 个函数，显式禁用 read_inbox_messages）
        chat.enqueue(make_finish_completion("冻结视图完成"))
        await manager.consult_frozen_avatar(alice, question="检查可跟进事项")
        frozen_tools = chat.calls[-1]["tools"]
        assert frozen_tools is not None
        frozen_names = {t["function"]["name"] for t in frozen_tools}
        assert frozen_names == {
            "read_memory_overview",
            "recall_memory",
            "list_memories",
            "leave_guidance_note",
            "finish_task",
        }
        assert "read_inbox_messages" not in frozen_names
        _assert_definitions_clean(frozen_tools)
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_feedback_only_hooks_render_readable_chinese_without_json_shell(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """逐一实跑 8 个业务工具与 leave_guidance_note，断言 FeedbackOnlyHook 输出无 JSON 外壳/堆栈/内部 ID 且区分未送达。"""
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

    work_note_svc = WorkNoteService(note_repo)
    artifact_svc = ArtifactService(art_repo, data_dir=tmp_path, policy=policy)
    relay_svc = RelayService(emp_repo, relay_repo, policy=policy, artifact_service=artifact_svc)

    # 绑定成功的测试回执回调以验证 succeeded 分支。
    async def _ok_out(_relay) -> bool:
        return True

    async def _ok_rcpt(_relay, _actor) -> bool:
        return True

    relay_svc.bind_callbacks(on_outbound_relay=_ok_out, on_relay_reply_receipt=_ok_rcpt)
    guide_svc = GuidanceNoteService(guide_repo)

    tools = build_foreground_wisp_tools(
        owner_employee_id=alice.employee_id,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        max_hops=3,
    )
    registry = ToolRegistry(list(tools))

    def _assert_clean_feedback(text: str | None) -> None:
        assert text and text.strip(), "工具反馈正文不能为空"
        stripped = text.strip()
        assert not (stripped.startswith("{") and stripped.endswith("}")), f"禁止返回 JSON 外壳：{text}"
        assert "Traceback" not in text
        assert "auth_subject" not in text
        assert "wisp_tree_id" not in text

    args_a = registry.entries["append_work_note"].arguments_model(
        content="发布窗口固定为每周三晚间。",
        category="process",
        tags=["发布"],
        visibility="shareable",
        idempotency_key="k-1",
    )
    res1 = await registry.execute("append_work_note", args_a, hook_context=ToolHookContext())
    _assert_clean_feedback(res1.result.content.text)
    assert "已记录工作笔记" in (res1.result.content.text or "")
    note_id = str(res1.result.tool_result["note_id"])

    res_dup = await registry.execute("append_work_note", args_a, hook_context=ToolHookContext())
    _assert_clean_feedback(res_dup.result.content.text)
    assert "未重复写入" in (res_dup.result.content.text or "")

    args_c = registry.entries["mark_correction_or_withdraw"].arguments_model(
        target_note_id=note_id,
        action="correct",
        corrected_content="发布窗口调整为每周四晚间。",
    )
    res_c = await registry.execute("mark_correction_or_withdraw", args_c, hook_context=ToolHookContext())
    _assert_clean_feedback(res_c.result.content.text)
    new_note_id = str(res_c.result.tool_result["new_note_id"])

    args_w = registry.entries["mark_correction_or_withdraw"].arguments_model(
        target_note_id=new_note_id,
        action="withdraw",
    )
    res_w1 = await registry.execute("mark_correction_or_withdraw", args_w, hook_context=ToolHookContext())
    _assert_clean_feedback(res_w1.result.content.text)
    res_w2 = await registry.execute("mark_correction_or_withdraw", args_w, hook_context=ToolHookContext())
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
        registry.entries["find_colleague_wisp"].arguments_model(query="周明远"),
        hook_context=ToolHookContext(),
    )
    _assert_clean_feedback(res_f.result.content.text)
    assert bob.display_name in (res_f.result.content.text or "")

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
