"""前台个人 Wisp 离线端到端验收：双轨隔离、真实投递与失败区分、动态快照零正文、业务守卫与冻结分身。"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from agent_core import ToolRegistry
from agent_core.core.tool.hooks import ToolHookContext

from app.agent.wisp import WispAgentManager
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
from app.service.auth import AuthenticatedEmployee
from app.service.errors import BusinessPolicyError, ResourceNotFoundError
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.agent.wisp.tool import build_foreground_wisp_tools
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)


def _build_env(
    mysql: MySQLResource,
    tmp_path: Path,
    *,
    context_window_tokens: int | None = None,
    max_completion_tokens: int | None = None,
):
    base = load_settings()
    llm_kwargs: dict[str, int] = {}
    if context_window_tokens is not None:
        llm_kwargs["context_window_tokens"] = context_window_tokens
    if max_completion_tokens is not None:
        llm_kwargs["max_completion_tokens"] = max_completion_tokens
    llm_settings = LLMSettings(**llm_kwargs)
    settings = Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            auth_secret_key="test-secret-key-for-t012-only-32bytes",
            access_token_expire_minutes=60,
        ),
        mysql=base.mysql,
        wisp=WispPolicySettings(max_hops=3, voice_proactive_enabled=True, voice_cooldown_seconds=5, guidance_max_active=2),
        hy_memory=HyMemorySettings(
            storage_dir=tmp_path / "hy_memory",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        ),
        llm=llm_settings,
    )
    emp_repo = EmployeeRepository(mysql)
    art_repo = ArtifactRepository(mysql)
    note_repo = WorkNoteRepository(mysql)
    relay_repo = RelayRepository(mysql, max_hops=settings.wisp.max_hops)
    guide_repo = GuidanceNoteRepository(mysql, max_active=settings.wisp.guidance_max_active)

    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    work_note_svc = WorkNoteService(note_repo, artifact_service=artifact_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guidance_svc = GuidanceNoteService(guide_repo)

    chat = FakeChatProvider()
    hm_client = FakeHyMemoryClient()
    manager = WispAgentManager(
        settings=settings,
        mysql=mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guidance_svc,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm_client),
    )
    manager.start()
    relay_svc.bind_callbacks(
        on_outbound_relay=manager.handle_outbound_relay_callback,
        on_relay_reply_receipt=manager.handle_relay_reply_receipt_callback,
        on_owner_direct_reply_notice=manager.handle_owner_direct_reply_notice_callback,
    )
    return {
        "emp_repo": emp_repo,
        "relay_repo": relay_repo,
        "work_note_svc": work_note_svc,
        "artifact_svc": artifact_svc,
        "relay_svc": relay_svc,
        "guidance_svc": guidance_svc,
        "chat": chat,
        "hm_client": hm_client,
        "manager": manager,
    }


@pytest.mark.asyncio
async def test_plan_a_direct_reply_isolated_and_main_session_blocked(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证方案 A 受限评估隔离、直答透明通知实投、回执送达与主会话禁 reply_direct。"""
    env = _build_env(isolated_mysql, tmp_path)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    relay_repo: RelayRepository = env["relay_repo"]
    try:
        alice = await env["emp_repo"].create(
            employee_id="emp-a", display_name="Alice", auth_subject="sub-a", wisp_tree_id="tree-a", department="产品", title="PM"
        )
        bob = await env["emp_repo"].create(
            employee_id="emp-b", display_name="Bob", auth_subject="sub-b", wisp_tree_id="tree-b", department="后端", title="TL"
        )
        carol = await env["emp_repo"].create(
            employee_id="emp-c", display_name="Carol", auth_subject="sub-c", wisp_tree_id="tree-c", department="运维", title="SRE"
        )

        chat.enqueue(make_finish_completion("收到你的私密吐槽，绝对不外传。"))
        t_priv = await manager.submit_user_message(bob, message="秘密暗号_PRIVATE_HISTORY_7788")
        await t_priv.result()

        priv_note = (
            await env["work_note_svc"].append_note(
                bob.employee_id, content="秘密预算数字_PRIVATE_NOTE_9988", category="fact", visibility="private"
            )
        ).note
        share_note = (
            await env["work_note_svc"].append_note(
                bob.employee_id, content="周四 20:00 执行 v2.3 灰度发布。", category="fact", visibility="shareable"
            )
        ).note
        await env["artifact_svc"].upload_artifact(
            bob.employee_id,
            filename="secret.txt",
            content_bytes="机密原件内容_SECRET_ART_5566".encode("utf-8"),
            mime_type="text/plain",
        )
        await env["relay_svc"].send_outbound_relay(
            carol.employee_id,
            to_employee_id=bob.employee_id,
            intent="notify",
            summary="无关传话_CAROL_RELAY_4433",
            no_reply_needed=True,
        )

        ask_relay = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="本周灰度发布定在何时？",
        )

        with pytest.raises(BusinessPolicyError) as exc_info:
            await env["relay_svc"].resolve_relay(
                bob.employee_id,
                relay_id=ask_relay.relay_id,
                action="reply_direct",
                reply_summary="试图从主会话直答",
                cited_note_ids=[share_note.note_id],
                restricted_relay_id=None,
            )
        assert exc_info.value.code == "direct_reply_restricted_only"

        def _eval_step1(messages, tools, _idx):
            tool_names = {t["function"]["name"] for t in (tools or [])}
            assert tool_names == {
                "recall_my_context",
                "read_shareable_work_note",
                "resolve_relay",
                "finish_task",
            }
            joined = json.dumps(messages, ensure_ascii=False)
            assert "秘密暗号_PRIVATE_HISTORY_7788" not in joined
            assert "无关传话_CAROL_RELAY_4433" not in joined
            return make_tool_call_completion(
                "recall_my_context",
                {"visibility": "all", "include_artifacts": True, "include_relays": True},
            )

        def _eval_step2(messages, _tools, _idx):
            joined = json.dumps(messages, ensure_ascii=False)
            assert "周四 20:00 执行 v2.3 灰度发布。" in joined
            assert "秘密预算数字_PRIVATE_NOTE_9988" not in joined
            assert "secret.txt" not in joined
            assert "无关传话_CAROL_RELAY_4433" not in joined
            return make_tool_call_completion(
                "resolve_relay",
                {
                    "relay_id": ask_relay.relay_id,
                    "action": "reply_direct",
                    "reply_summary": "根据已共享记录，周四 20:00 执行 v2.3 灰度发布。",
                    "cited_note_ids": [share_note.note_id],
                },
            )

        chat.enqueue(
            _eval_step1,
            _eval_step2,
            make_finish_completion("已按共享笔记直答并留透明通知。"),
            make_finish_completion("Alice 已收到直答回执。"),
            make_finish_completion("Bob 已收到透明通知。"),
        )
        await manager.evaluate_inbound_relay_restricted(bob, ask_relay)
        await manager.wait_background_tasks()

        updated = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=ask_relay.relay_id)
        assert updated is not None
        assert updated.status == "answered_direct"
        assert updated.owner_notified_at is not None
        assert updated.cited_note_ids == (share_note.note_id,)

        # 确认 Alice 收到回执且 Bob 主树收到包含关联 ID / 摘要 / 引用 ID 的透明通知
        alice_tree = await manager.get_tree_view(alice)
        assert alice_tree is not None
        assert any(n.source == "business" and ask_relay.relay_id in n.question for n in alice_tree.nodes)
        bob_tree = await manager.get_tree_view(bob)
        assert bob_tree is not None
        assert any(
            n.source == "business"
            and "透明通知" in n.question
            and share_note.note_id in n.question
            and ask_relay.correlation_id in n.question
            for n in bob_tree.nodes
        )

        # 引用 private 笔记仍被强拦截
        ask_relay_2 = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="预算多少？",
        )
        with pytest.raises(BusinessPolicyError) as exc_priv:
            await env["relay_svc"].resolve_relay(
                bob.employee_id,
                relay_id=ask_relay_2.relay_id,
                action="reply_direct",
                reply_summary="试图泄漏私密笔记",
                cited_note_ids=[priv_note.note_id],
                restricted_relay_id=ask_relay_2.relay_id,
            )
        assert exc_priv.value.code == "cited_note_not_shareable"
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_notify_delivery_close_routing_on_turn_complete_and_exception_escalation(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """回归 Audit #2：notify 实投接收树、on_turn_complete 覆盖主树业务任务、异常时超过 50 条仍按 ID 转主人确认、发起人关闭通知对方、投递失败诚实报错。"""
    env = _build_env(isolated_mysql, tmp_path)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    relay_repo: RelayRepository = env["relay_repo"]
    try:
        alice = await env["emp_repo"].create(
            employee_id="emp-n-a", display_name="赵一", auth_subject="sub-na", wisp_tree_id="tree-na"
        )
        bob = await env["emp_repo"].create(
            employee_id="emp-n-b", display_name="钱二", auth_subject="sub-nb", wisp_tree_id="tree-nb"
        )

        # 追踪 on_turn_complete 调用次数（主树 user/business 必调，受限/冻结不调）
        alice_mem = manager.get_memory_scope(alice)
        bob_mem = manager.get_memory_scope(bob)
        otc_calls: list[str] = []

        orig_alice_otc = alice_mem.on_turn_complete
        orig_bob_otc = bob_mem.on_turn_complete

        async def _wrap_alice(*, run_evolve: bool = True):
            otc_calls.append(f"alice:{run_evolve}")
            return await orig_alice_otc(run_evolve=run_evolve)

        async def _wrap_bob(*, run_evolve: bool = True):
            otc_calls.append(f"bob:{run_evolve}")
            return await orig_bob_otc(run_evolve=run_evolve)

        alice_mem.on_turn_complete = _wrap_alice  # type: ignore[method-assign]
        bob_mem.on_turn_complete = _wrap_bob  # type: ignore[method-assign]

        # 1. notify 提交为 closed 且真实投递到 Bob 主树 source='business' 并触发 Bob on_turn_complete
        call_before = len(chat.calls)
        chat.enqueue(make_finish_completion("收到赵一的单向通知。"))
        notify_relay, delivered = await env["relay_svc"].send_outbound_relay(
            alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="notify",
            summary="今晚十点切换网关证书。",
            no_reply_needed=True,
        )
        assert notify_relay.status == "closed"
        assert delivered is True
        await manager.wait_background_tasks()
        assert len(chat.calls) > call_before
        bob_tree = await manager.get_tree_view(bob)
        assert bob_tree is not None and any(
            n.source == "business" and "今晚十点切换网关证书。" in n.question for n in bob_tree.nodes
        )
        assert "bob:True" in otc_calls

        # 2. 写入 52 条更新的 waiting_reply 记录，验证较老目标在受限评估抛异常时仍按 ID 保守转 pending_owner_review
        target_ask = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="最老目标需要异常兜底",
        )
        for i in range(52):
            await relay_repo.create_outbound(
                owner_employee_id=alice.employee_id,
                to_employee_id=bob.employee_id,
                intent="ask",
                summary=f"填充协同记录 #{i}",
            )

        def _boom(_messages, _tools, _idx):
            raise RuntimeError("模拟评估模型异常")

        chat.enqueue(_boom)
        ok_cb = await manager.handle_outbound_relay_callback(target_ask)
        assert ok_cb is False
        reloaded_target = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=target_ask.relay_id)
        assert reloaded_target is not None and reloaded_target.status == "pending_owner_review"

        # 3. 发起人 Alice 关闭协同，回执必须送达另一参与方 Bob（非 Alice 本人）
        close_relay_obj = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="稍后确认即可",
        )
        chat.enqueue(make_finish_completion("收到关闭通知。"))
        close_outcome = await env["relay_svc"].resolve_relay(
            alice.employee_id,
            relay_id=close_relay_obj.relay_id,
            action="close",
            expected_version=close_relay_obj.version,
        )
        assert close_outcome.delivered is True
        await manager.wait_background_tasks()
        bob_tree_after = await manager.get_tree_view(bob)
        assert bob_tree_after is not None and any(
            n.source == "business" and "已关闭" in n.question and close_relay_obj.relay_id in n.question
            for n in bob_tree_after.nodes
        )

        # 4. 投递失败时工具必须返回 status='failed' 并区分 committed=True, delivered=False
        async def _fail_out(_relay) -> bool:
            return False

        env["relay_svc"].bind_callbacks(on_outbound_relay=_fail_out)
        alice_tools = ToolRegistry(
            list(
                build_foreground_wisp_tools(
                    owner_employee_id=alice.employee_id,
                    work_note_service=env["work_note_svc"],
                    artifact_service=env["artifact_svc"],
                    relay_service=env["relay_svc"],
                    max_hops=3,
                )
            )
        )
        fail_res = await alice_tools.execute(
            "send_wisp_message",
            alice_tools.entries["send_wisp_message"].arguments_model(
                to_employee_id=bob.employee_id,
                intent="notify",
                summary="测试失败投递诚实返回",
                no_reply_needed=True,
            ),
            hook_context=ToolHookContext(),
        )
        assert fail_res.result.status == "failed"
        assert fail_res.result.tool_result["committed"] is True
        assert fail_res.result.tool_result["delivered"] is False
        assert "请勿重复调用" in (fail_res.result.content.text or "")
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_dynamic_snapshot_no_summary_exact_count_and_business_guards(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """回归 Audit #3 & #6：动态快照零短正文且精确统计 >10 条；同父同摘要防重；待审原件禁跨同事转发。"""
    env = _build_env(isolated_mysql, tmp_path)
    manager: WispAgentManager = env["manager"]
    relay_repo: RelayRepository = env["relay_repo"]
    try:
        alice = await env["emp_repo"].create(
            employee_id="emp-g-a", display_name="孙甲", auth_subject="sub-ga", wisp_tree_id="tree-ga"
        )
        bob = await env["emp_repo"].create(
            employee_id="emp-g-b", display_name="李乙", auth_subject="sub-gb", wisp_tree_id="tree-gb"
        )

        # 插入 12 条 pending_owner_review（含短敏感摘要）
        secret_short = "短正文绝不能泄露"
        for i in range(12):
            r = await relay_repo.create_outbound(
                owner_employee_id=bob.employee_id,
                to_employee_id=alice.employee_id,
                intent="ask" if i % 2 == 0 else "handoff",
                summary=secret_short if i == 0 else f"隐藏正文_{i}",
            )
            await relay_repo.request_owner_review(
                owner_employee_id=alice.employee_id,
                relay_id=r.relay_id,
                expected_version=r.version,
            )

        snapshot = await manager.build_dynamic_context_snapshot(alice.employee_id)
        assert "12 条" in snapshot
        assert "另有 2 条待确认协同" in snapshot
        assert "来自 李乙 的问询待确认" in snapshot
        assert secret_short not in snapshot
        assert "隐藏正文_" not in snapshot
        assert "relay_id" not in snapshot
        assert alice.wisp_tree_id not in snapshot

        # 同 parent_relay_id + 同归一化摘要防重
        parent = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="notify",
            summary="父消息",
            no_reply_needed=True,
        )
        await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="请确认  部署窗口",
            correlation_id=parent.correlation_id,
            parent_relay_id=parent.relay_id,
        )
        with pytest.raises(BusinessPolicyError) as dup_exc:
            await env["relay_svc"].send_outbound_relay(
                alice.employee_id,
                to_employee_id=bob.employee_id,
                intent="ask",
                summary="请确认 部署窗口",
                correlation_id=parent.correlation_id,
                parent_relay_id=parent.relay_id,
            )
        assert dup_exc.value.code == "duplicate_outbound_relay"

        # 待审原件 ID 或正文片段禁止随协同外发
        sealed = await env["artifact_svc"].upload_artifact(
            alice.employee_id,
            filename="confidential.txt",
            content_bytes="高度机密薪酬方案核心数据_2026Q4".encode("utf-8"),
            mime_type="text/plain",
        )
        with pytest.raises(BusinessPolicyError) as leak_id_exc:
            await env["relay_svc"].send_outbound_relay(
                alice.employee_id,
                to_employee_id=bob.employee_id,
                intent="ask",
                summary=f"帮我看下这份文件 {sealed.artifact.artifact_id}",
            )
        assert leak_id_exc.value.code == "sealed_artifact_forbidden"

        with pytest.raises(BusinessPolicyError) as leak_text_exc:
            await env["relay_svc"].send_outbound_relay(
                alice.employee_id,
                to_employee_id=bob.employee_id,
                intent="ask",
                summary="转达：高度机密薪酬方案核心数据_2026Q4",
            )
        assert leak_text_exc.value.code == "sealed_artifact_forbidden"

        # 切换为公开后允许正常引用传递
        await env["artifact_svc"].update_visibility(
            alice.employee_id,
            artifact_id=sealed.artifact.artifact_id,
            visibility="shareable",
        )

        async def _ok_out(_r) -> bool:
            return True

        env["relay_svc"].bind_callbacks(on_outbound_relay=_ok_out)
        approved_relay, ok_deliv = await env["relay_svc"].send_outbound_relay(
            alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="notify",
            summary="转达：高度机密薪酬方案核心数据_2026Q4",
            no_reply_needed=True,
        )
        assert approved_relay.status == "closed" and ok_deliv is True
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_artifact_cross_owner_isolation_and_frozen_avatar_guidance(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证 inspect_artifact 越权拦截、冻结分身不污染主树、小纸条自动进入下次 dynamic_context 且无内部 ID。"""
    env = _build_env(isolated_mysql, tmp_path)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        alice = await env["emp_repo"].create(
            employee_id="emp-a2", display_name="陈安然", auth_subject="sub-a2", wisp_tree_id="tree-a2", department="财务", title="会计"
        )
        bob = await env["emp_repo"].create(
            employee_id="emp-b2", display_name="吴致远", auth_subject="sub-b2", wisp_tree_id="tree-b2", department="法务", title="顾问"
        )

        uploaded = await env["artifact_svc"].upload_artifact(
            alice.employee_id, filename="ledger.csv", content_bytes="项目,金额\nA,100".encode("utf-8"), mime_type="text/csv"
        )
        assert uploaded.artifact.visibility == "private"
        with pytest.raises(ResourceNotFoundError):
            await env["artifact_svc"].inspect_artifact(bob.employee_id, artifact_id=uploaded.artifact.artifact_id)

        chat.enqueue(make_finish_completion("收到，已记录你的偏好。"))
        t1 = await manager.submit_user_message(alice, message="你好，我是财务陈安然。")
        await t1.result()
        await manager.wait_background_tasks()

        tree_before = await manager.get_tree_view(alice)
        assert tree_before is not None
        node_count_before = len(tree_before.nodes)
        head_before = tree_before.head

        def _avatar_step(_messages, tools, _idx):
            tool_names = {t["function"]["name"] for t in (tools or [])}
            assert tool_names == {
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
            return make_tool_call_completion(
                "leave_guidance_note",
                {"topic": "发票抬头核对", "guidance_text": "下次对话时顺便确认新供应商发票抬头是否变更。"},
            )

        chat.enqueue(_avatar_step, make_finish_completion("已留下小纸条。"))
        await manager.consult_frozen_avatar(alice, question="发现新供应商抬头存在疑问，请留个提醒。")

        tree_after = await manager.get_tree_view(alice)
        assert tree_after is not None
        assert len(tree_after.nodes) == node_count_before
        assert tree_after.head == head_before

        active_notes = await env["guidance_svc"].list_active(alice.employee_id)
        assert len(active_notes) == 1
        gid = active_notes[0].guidance_id

        seen_context: list[str] = []

        def _next_turn(messages, _tools, _idx):
            seen_context.append(json.dumps(messages, ensure_ascii=False))
            return make_finish_completion("好的，顺便问下新供应商发票抬头有变化吗？")

        chat.enqueue(_next_turn)
        t2 = await manager.submit_user_message(alice, message="今天忙完了。")
        await t2.result()
        assert seen_context
        joined = seen_context[0]
        assert "发票抬头核对" in joined
        assert "下次对话时顺便确认新供应商发票抬头是否变更。" in joined
        assert gid not in joined
        assert alice.wisp_tree_id not in joined
        assert "auth_subject" not in joined
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_restricted_eval_zero_artifact_and_other_relay_reads_plus_create_failure_escalation(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """回归 REWORK #2 #1：受限直答期间 list_artifacts / read_bytes / list_for_owner 严格 0 次；shareable 笔记入口拦截待审原件；create 失败仍保守转主人确认。"""
    env = _build_env(isolated_mysql, tmp_path)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    relay_repo: RelayRepository = env["relay_repo"]
    artifact_svc: ArtifactService = env["artifact_svc"]
    work_note_svc: WorkNoteService = env["work_note_svc"]
    try:
        alice = await env["emp_repo"].create(
            employee_id="emp-z-a", display_name="零读甲", auth_subject="sub-za", wisp_tree_id="tree-za"
        )
        bob = await env["emp_repo"].create(
            employee_id="emp-z-b", display_name="零读乙", auth_subject="sub-zb", wisp_tree_id="tree-zb"
        )

        # 上传与问题无关的 private memo.txt
        memo = await artifact_svc.upload_artifact(
            bob.employee_id,
            filename="memo.txt",
            content_bytes="无关待审备忘录内容_99112233".encode("utf-8"),
            mime_type="text/plain",
        )
        assert memo.artifact.visibility == "private"

        # 笔记 shareable 入口拦截 pending 原件 ID 与正文片段；private 仍可写入
        priv_memo_note = (
            await work_note_svc.append_note(
                bob.employee_id,
                content="无关待审备忘录内容_99112233",
                category="fact",
                visibility="private",
            )
        ).note
        with pytest.raises(BusinessPolicyError) as exc_s1:
            await work_note_svc.append_note(
                bob.employee_id,
                content="引用：无关待审备忘录内容_99112233",
                category="fact",
                visibility="shareable",
            )
        assert exc_s1.value.code == "sealed_artifact_forbidden"
        with pytest.raises(BusinessPolicyError) as exc_s2:
            await work_note_svc.update_visibility(
                bob.employee_id,
                note_id=priv_memo_note.note_id,
                visibility="shareable",
                expected_version=priv_memo_note.version,
            )
        assert exc_s2.value.code == "sealed_artifact_forbidden"

        # 合法 shareable 笔记
        share_note = (
            await work_note_svc.append_note(
                bob.employee_id,
                content="每周五下午四点汇总变更窗口。",
                category="process",
                visibility="shareable",
            )
        ).note
        ask = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="变更窗口何时汇总？",
        )

        # 给 list_artifacts / artifacts 下 Path.read_bytes / RelayRepository.list_for_owner 安装 spy
        counts = {"list_artifacts": 0, "read_bytes": 0, "list_relays": 0}
        list_artifact_visibilities: list[object] = []
        orig_list_artifacts = ArtifactService.list_artifacts
        orig_read_bytes = Path.read_bytes
        orig_list_relays = RelayRepository.list_for_owner
        artifacts_root = artifact_svc.artifacts_root

        async def _spy_list_artifacts(self, *args, **kwargs):
            counts["list_artifacts"] += 1
            list_artifact_visibilities.append(kwargs.get("visibility"))
            return await orig_list_artifacts(self, *args, **kwargs)

        def _spy_read_bytes(self: Path):
            if self.resolve().is_relative_to(artifacts_root):
                counts["read_bytes"] += 1
            return orig_read_bytes(self)

        async def _spy_list_relays(self, *args, **kwargs):
            counts["list_relays"] += 1
            return await orig_list_relays(self, *args, **kwargs)

        monkeypatch.setattr(ArtifactService, "list_artifacts", _spy_list_artifacts)
        monkeypatch.setattr(Path, "read_bytes", _spy_read_bytes)
        monkeypatch.setattr(RelayRepository, "list_for_owner", _spy_list_relays)

        def _finish_eval_check(messages, _tools, _idx):
            # 受限评估视图内仅允许按 visibility='shareable' 查本人公开原件元数据；零读盘、零无关传话、且绝不泄露 private memo.txt。
            assert counts["read_bytes"] == 0 and counts["list_relays"] == 0, counts
            assert list_artifact_visibilities == ["shareable"], list_artifact_visibilities
            joined = json.dumps(messages, ensure_ascii=False)
            assert "memo.txt" not in joined
            assert "无关待审备忘录内容_99112233" not in joined
            return make_finish_completion("已完成直答。")

        chat.enqueue(
            make_tool_call_completion("recall_my_context", {"visibility": "all", "include_artifacts": True, "include_relays": True}),
            make_tool_call_completion(
                "resolve_relay",
                {
                    "relay_id": ask.relay_id,
                    "action": "reply_direct",
                    "reply_summary": "根据已共享记录，每周五下午四点汇总变更窗口。",
                    "cited_note_ids": [share_note.note_id],
                },
            ),
            _finish_eval_check,
            make_finish_completion("Alice 收到回执。"),
            make_finish_completion("Bob 收到透明通知。"),
        )
        await manager.evaluate_inbound_relay_restricted(bob, ask)
        await manager.wait_background_tasks()

        assert counts["read_bytes"] == 0, counts
        assert list_artifact_visibilities == ["shareable"], list_artifact_visibilities
        updated = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=ask.relay_id)
        assert updated is not None and updated.status == "answered_direct"

        # 独立评估 runtime.create 失败也必须按绑定 ID 保守转交主人确认
        ask_fail = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="测试 create 失败兜底升级",
        )
        assert manager._runtime is not None
        orig_create = manager._runtime.create

        async def _broken_create(*args, **kwargs):
            if str(kwargs.get("tree_id", "")).startswith("relay-eval-"):
                raise RuntimeError("模拟 runtime.create 失败")
            return await orig_create(*args, **kwargs)

        monkeypatch.setattr(manager._runtime, "create", _broken_create)
        cb_ok = await manager.handle_outbound_relay_callback(ask_fail)
        assert cb_ok is False
        escalated = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=ask_fail.relay_id)
        assert escalated is not None and escalated.status == "pending_owner_review"
    finally:
        await manager.close()
