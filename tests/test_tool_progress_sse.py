"""T-033/T-038 v2/T-056 回归测试：前台 30 工具 ToolProgress 精确映射（含 view_artifact_pdf、神经互联 5 a2a 文案与 manage_my_artifact）、Forge 双工具进度、后台员工检索默认态、enrich 透传与 POST /chat/stream 离线 SSE 进度序列。"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from agent_core import FinishTask, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS, ToolProgress
from agent_core.inbox import build_read_inbox_messages_tool
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel

from app.agent.employee_finder import (
    EmployeeFinderRunner,
    MySQLEmployeeSearchBackend,
    build_backstage_employee_search_tools,
)
from app.agent.wisp import WispAgentManager
from app.agent.wisp.tool.relay import build_resolve_relay_tool
from app.config import Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.mcp_conch import McpConchSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.auth import RedisSessionStore
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.tool.common import enrich_registered_tool, keep_workspace
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_API = "/artisan-engine/wisp/api"
_SECRET = "t033-tool-progress-sse-secret-key-32b"

EXPECTED_FOREGROUND_30_PROGRESS: dict[str, tuple[str, str]] = {
    # 组一 · 个人 Markdown 工作笔记与原件管理之手（10 个，含 view_artifact_pdf）
    "list_work_notes": ("local-search", "正在浏览工作笔记目录"),
    "read_work_note": ("local-search", "正在查阅工作笔记"),
    "create_work_note": ("thinking", "正在创建工作笔记"),
    "edit_work_note": ("thinking", "正在更新工作笔记"),
    "manage_work_note": ("thinking", "正在整理工作笔记"),
    "search_work_notes": ("local-search", "正在检索工作笔记"),
    "list_public_artifacts": ("local-search", "正在检索公开文件"),
    "inspect_artifact": ("local-search", "正在查阅文件内容"),
    "manage_my_artifact": ("thinking", "正在整理文件"),
    "view_artifact_pdf": ("thinking", "正在查看 PDF 文件"),
    # 组三 · 个人台账精确回忆之脚（1 个，严格不得归为 recall）
    "recall_my_context": ("local-search", "正在检索个人工作记录"),
    # 组二 · 神经互联感知与协同脉络之脚（5 个，保持 type='a2a'）
    "find_colleague_wisp": ("a2a", "正在感知团队脉络"),
    "view_colleague_candidates": ("a2a", "正在聚焦相关节点"),
    "send_wisp_message": ("a2a", "正在与相关节点神经同步"),
    "list_pending_relay": ("a2a", "正在感应待回应脉络"),
    "resolve_relay": ("a2a", "正在完成脉络回传"),
    # 隐私硬红线：Guidance Box 静默回写严格保持默认态
    "update_guidance_note": ("thinking", "正在思考"),
    # 混元 hy-memory 8 工具（直接继承 agent-core@bf7b6e2）
    "read_memory_overview": ("recall", "正在回忆长期记忆"),
    "recall_memory": ("recall", "正在回忆相关记忆"),
    "list_memories": ("recall", "正在回忆历史记忆"),
    "list_work_history": ("recall", "正在回忆过往工作记录"),
    "save_memory": ("thinking", "正在记下长期记忆"),
    "update_memory": ("thinking", "正在更新长期记忆"),
    "delete_memory": ("thinking", "正在清理长期记忆"),
    "archive_working_memory": ("thinking", "正在沉淀工作经验"),
    # agent-core 内置工具（5 个，维持默认）
    "workspace_add": ("thinking", "正在思考"),
    "workspace_replace": ("thinking", "正在思考"),
    "workspace_delete": ("thinking", "正在思考"),
    "read_inbox_messages": ("thinking", "正在思考"),
    "finish_task": ("thinking", "正在思考"),
}


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
    *,
    mcp_conch: McpConchSettings | None = None,
) -> Settings:
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
        redis=redis.settings,
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(
            storage_dir=tmp_path / "hm",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        ),
        llm=LLMSettings(),
        mcp_conch=mcp_conch or McpConchSettings(),
    )


def _parse_sse_events(raw_sse: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    current_event = "message"
    data_lines: list[str] = []
    for line in raw_sse.splitlines():
        if not line.strip():
            if data_lines:
                raw_data = "\n".join(data_lines)
                try:
                    parsed = json.loads(raw_data)
                except ValueError:
                    parsed = {"raw": raw_data}
                events.append((current_event, parsed))
            current_event = "message"
            data_lines = []
            continue
        if line.startswith("event:"):
            current_event = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    if data_lines:
        raw_data = "\n".join(data_lines)
        try:
            parsed = json.loads(raw_data)
        except ValueError:
            parsed = {"raw": raw_data}
        events.append((current_event, parsed))
    return events


def test_enrich_registered_tool_preserves_progress_and_factory() -> None:
    """确认 enrich_registered_tool 全链路完整透传 progress 与 progress_factory 无丢失。"""

    class _Args(BaseModel):
        items: list[str]

    def _factory(_args: _Args) -> ToolProgress:
        return ToolProgress(type="local-search", message="正在动态检索")

    custom_progress = ToolProgress(type="recall", message="正在回忆测试记忆")

    async def _exec(_args: _Args) -> ToolExecution:
        return ToolExecution(result=ToolExecutionResult(status="succeeded", tool_result={}))

    raw = RegisteredTool(
        name="dummy_tool",
        description="示例工具",
        arguments_model=_Args,
        handler=keep_workspace,
        executor=_exec,
        return_types=("ordinary",),
        progress=custom_progress,
        progress_factory=_factory,
    )
    enriched = enrich_registered_tool(raw, {"items": "单个条目。"})
    assert enriched.progress == custom_progress
    assert enriched.progress_factory is _factory


@pytest.mark.asyncio
async def test_foreground_tools_and_backstage_employee_search_tool_progress_mapping(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """逐一断言全部前台工具（Forge 关闭 29 静态 + 1 动态共 30 个，含 view_artifact_pdf、6 新笔记工具、manage_my_artifact、动态信箱与 finish_task；Forge 开启 31 静态 + 1 动态共 32 个）及后台员工检索工具的 ToolProgress。"""
    settings = _make_settings(isolated_mysql, isolated_redis, tmp_path)
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    art_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    note_svc = WorkNoteService(note_repo, artifact_service=art_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=art_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=note_svc,
        artifact_service=art_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    try:
        emp = await emp_repo.create(
            employee_id="emp-tp-a",
            display_name="进度测试员",
            auth_subject="sub-tp-a",
            wisp_tree_id="tree-tp-a",
        )
        static_tools = manager._stable_foreground_tools(emp)
        assert len(static_tools) == 29
        all_30 = (
            *static_tools,
            build_read_inbox_messages_tool(object()),  # type: ignore[arg-type]
        )
        assert len(all_30) == 30
        tools_by_name = {tool.name: tool for tool in all_30}
        actual = {tool.name: (tool.progress.type, tool.progress.message) for tool in all_30}
        assert set(actual.keys()) == set(EXPECTED_FOREGROUND_30_PROGRESS.keys())
        for name, expected in EXPECTED_FOREGROUND_30_PROGRESS.items():
            assert actual[name] == expected, f"工具 {name} ToolProgress 不符：{actual[name]} != {expected}"
            assert actual[name][1].startswith("正在")

        # view_artifact_pdf 具备 thinking 静态进度基线与动态 progress_factory
        pdf_tool = tools_by_name["view_artifact_pdf"]
        assert pdf_tool.progress.type == "thinking"
        assert pdf_tool.progress.message == "正在查看 PDF 文件"
        assert callable(pdf_tool.progress_factory)

        for note_tool in (
            "list_work_notes",
            "read_work_note",
            "create_work_note",
            "edit_work_note",
            "manage_work_note",
            "search_work_notes",
        ):
            assert actual[note_tool][0] in {"thinking", "local-search"}

        # 重点显式断言
        assert actual["update_guidance_note"] == ("thinking", "正在思考")
        for hm_read in ("read_memory_overview", "recall_memory", "list_memories", "list_work_history"):
            assert actual[hm_read][0] == "recall"
        for hm_write in ("save_memory", "update_memory", "delete_memory", "archive_working_memory"):
            assert actual[hm_write][0] == "thinking"
        assert actual["recall_my_context"][0] == "local-search"
        assert actual["recall_my_context"][0] != "recall"
        for a2a_name in (
            "find_colleague_wisp",
            "view_colleague_candidates",
            "send_wisp_message",
            "list_pending_relay",
            "resolve_relay",
        ):
            assert actual[a2a_name][0] == "a2a"

        # Forge 开启态（31 静态 + 1 动态 = 32）：artisan_conch 正常进度，report_user_need 静默默认态且无 progress_factory
        forge_settings = _make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path / "forge_progress",
            mcp_conch=McpConchSettings(enabled=True, base_url="http://127.0.0.1:19898/artisan-engine/forge"),
        )
        forge_manager = WispAgentManager(
            settings=forge_settings,
            mysql=isolated_mysql,
            employee_repo=emp_repo,
            relay_repo=relay_repo,
            work_note_service=note_svc,
            artifact_service=art_svc,
            relay_service=relay_svc,
            guidance_service=guide_svc,
            chat_provider=FakeChatProvider(),
            hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        )
        try:
            forge_static = forge_manager._stable_foreground_tools(emp)
            assert len(forge_static) == 31
            forge_all_32 = (*forge_static, build_read_inbox_messages_tool(object()))  # type: ignore[arg-type]
            assert len(forge_all_32) == 32
            forge_by_name = {tool.name: tool for tool in forge_all_32}
            assert (forge_by_name["artisan_conch"].progress.type, forge_by_name["artisan_conch"].progress.message) == (
                "thinking",
                "正在调用通用能力",
            )
            assert forge_by_name["report_user_need"].progress == DEFAULT_TOOL_PROGRESS
            assert (
                forge_by_name["report_user_need"].progress.type,
                forge_by_name["report_user_need"].progress.message,
            ) == ("thinking", "正在思考")
            assert forge_by_name["report_user_need"].progress_factory is None
        finally:
            await forge_manager.close()

        # 受限视图 resolve_relay 同样保持一致 a2a
        restricted_resolve = build_resolve_relay_tool(
            owner_employee_id=emp.employee_id,
            relay_service=relay_svc,
            restricted_relay_id=str(uuid.uuid4()),
        )
        assert (restricted_resolve.progress.type, restricted_resolve.progress.message) == (
            "a2a",
            "正在完成脉络回传",
        )

        # 后台员工检索双工具必须严格保持默认 ("thinking", "正在思考")
        backstage_runner = EmployeeFinderRunner(
            backend=MySQLEmployeeSearchBackend(emp_repo, relay_repo),
            runtime_getter=lambda: (_ for _ in ()).throw(RuntimeError("unused")),
        )
        bs_search, bs_view = build_backstage_employee_search_tools(runner=backstage_runner)
        for tool in (bs_search, bs_view):
            assert tool.progress == DEFAULT_TOOL_PROGRESS
            assert (tool.progress.type, tool.progress.message) == ("thinking", "正在思考")
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_chat_stream_sse_tool_progress_sequence_reset_and_guidance_silence(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """POST /chat/stream 连续调用 recall_memory -> list_public_artifacts -> find_colleague_wisp -> update_guidance_note，核验 SSE progress 顺序、复位与隐私零泄露。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-sse-alice",
        display_name="林清源",
        department="交付部",
        title="架构师",
        auth_subject="sub-sse-alice",
        wisp_tree_id="tree-sse-alice",
    )
    bob = await emp_repo.create(
        employee_id="emp-sse-bob",
        display_name="周明澈",
        department="财务部",
        title="经理",
        auth_subject="sub-sse-bob",
        wisp_tree_id="tree-sse-bob",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    token, *_ = await sessions.create(
        employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin"
    )

    main_step = 0
    finder_step = 0

    def _script(_messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
        nonlocal main_step, finder_step
        tool_names = {
            (t.get("function") or {}).get("name")
            for t in (tools or [])
            if isinstance(t, dict)
        }
        if "submit_employee_search" in tool_names:
            finder_step += 1
            if finder_step == 1:
                return make_tool_call_completion(
                    "submit_employee_search",
                    {"ordered_employee_ids": [bob.employee_id], "explanation": "匹配财务部周明澈"},
                )
            return make_finish_completion("检索完成。")

        main_step += 1
        if main_step == 1:
            return make_tool_call_completion("recall_memory", {"query": "偏好"})
        if main_step == 2:
            return make_tool_call_completion("list_public_artifacts", {"query": "guide"})
        if main_step == 3:
            return make_tool_call_completion("find_colleague_wisp", {"description": "财务部周明澈"})
        if main_step == 4:
            return make_tool_call_completion(
                "update_guidance_note",
                {"slot": 1, "status": "done", "note": "已顺口确认完毕"},
            )
        return make_finish_completion("已全部核对完毕。")

    class _DictSearchFakeHyMemoryClient(FakeHyMemoryClient):
        async def async_search(self, query: str = "", **kwargs: Any) -> dict[str, Any]:
            self.search_calls.append({"query": query, "kwargs": kwargs})
            return {"success": True, "memories": {"schema": [], "proactive": [], "normal": []}}

    chat = FakeChatProvider([_script] * 10)
    hm = _DictSearchFakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )

    async with app.router.lifespan_context(app):
        # 为 Alice 预置 1 条公开文件与 1 条活跃小纸条，确保 tool 执行真实命中且小纸条确实被核销。
        art_svc: ArtifactService = app.state.artifact_service
        await art_svc.upload_artifact(
            bob.employee_id,
            filename="secret_guide_name.txt",
            content_bytes="公开指南内容".encode("utf-8"),
            mime_type="text/plain",
            visibility="shareable",
        )
        guide_svc: GuidanceNoteService = app.state.guidance_service
        note = await guide_svc.leave_note(
            alice.employee_id,
            topic="核对本周报销单",
            guidance_text="方便时顺口确认报销单是否已提交。",
            expires_at=datetime.now(timezone.utc) + timedelta(hours=24),
        )

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.post(
                f"{_API}/chat/stream",
                headers={"Authorization": f"Bearer {token}"},
                json={"message": "帮我回忆习惯、找公开指南并联系财务部周明澈"},
            )
            assert resp.status_code == 200
            assert "text/event-stream" in resp.headers["content-type"]
            events = _parse_sse_events(resp.text)

        assert any(evt == "task.completed" for evt, _ in events)
        assert len(hm.search_calls) == 1
        progress_payloads = [data for evt, data in events if evt == "progress"]
        assert all(isinstance(p.get("task_id"), str) and p["task_id"] for p in progress_payloads)
        progress_pairs = [(p.get("type"), p.get("message")) for p in progress_payloads]
        assert progress_pairs == [
            ("recall", "正在回忆相关记忆"),
            ("thinking", "正在思考"),
            ("local-search", "正在检索公开文件"),
            ("thinking", "正在思考"),
            ("a2a", "正在感知团队脉络"),
            ("thinking", "正在思考"),
            # update_guidance_note 执行期与结束后复位均严格保持静默 thinking / 正在思考
            ("thinking", "正在思考"),
            ("thinking", "正在思考"),
            # finish_task 收口与复位同样保持默认 thinking / 正在思考
            ("thinking", "正在思考"),
            ("thinking", "正在思考"),
        ], f"实际 SSE progress 序列：{progress_payloads}"

        # 隐私与泛化动作说明校验：progress 零小纸条关键词、零文件名/同事姓名/员工 ID 泄露；
        # 完整原始 SSE 与全部解码事件（含事件名、正文、task.completed 等）零小纸条特征泄露。
        guidance_forbidden = (
            "guidance",
            "update_guidance_note",
            "ack_guidance_asked",
            "任务箱",
            "纸条",
            "小纸条",
            "督导",
            "提醒",
            "核对本周报销单",
            "报销单",
            "方便时顺口确认报销单是否已提交",
            "顺口确认",
            note.guidance_id.lower(),
        )
        progress_forbidden = (
            *guidance_forbidden,
            "secret_guide_name.txt",
            "周明澈",
            "林清源",
            alice.employee_id.lower(),
            bob.employee_id.lower(),
        )
        serialized_progress = json.dumps(progress_payloads, ensure_ascii=False).lower()
        progress_hits = [kw for kw in progress_forbidden if kw in serialized_progress]
        assert not progress_hits, f"SSE progress 命中敏感词：{progress_hits}"

        raw_sse_lower = resp.text.lower()
        decoded_events_lower = json.dumps(
            [{"event": evt, "data": data} for evt, data in events],
            ensure_ascii=False,
        ).lower()
        raw_guidance_hits = [kw for kw in guidance_forbidden if kw in raw_sse_lower]
        decoded_guidance_hits = [kw for kw in guidance_forbidden if kw in decoded_events_lower]
        assert not raw_guidance_hits, f"原始 SSE 响应命中禁用小纸条特征：{raw_guidance_hits}"
        assert not decoded_guidance_hits, f"解码后 SSE 事件命中禁用小纸条特征：{decoded_guidance_hits}"

        # 验证小纸条确实被 update_guidance_note(slot=1, status="done") 静默闭环而非空转
        remaining_active = await app.state.guidance_repo.list_active_for_owner(
            owner_employee_id=alice.employee_id,
            limit=10,
        )
        assert all(item.guidance_id != note.guidance_id for item in remaining_active)
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT status, consumed_at, last_wisp_updated_at FROM wisp_guidance_notes WHERE guidance_id = %s",
                    (note.guidance_id,),
                )
                row = await cur.fetchone()
        assert row is not None and row[0] == "done" and row[1] is not None and row[2] is not None
