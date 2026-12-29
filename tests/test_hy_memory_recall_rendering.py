"""T-050 离线回归：agent-core@bf7b6e2 hy-memory 导出、默认开关、Schema 继承、多通道召回渲染与 list_memories 回归。"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from agent_core.hy_memory import (
    HY_MEMORY_RECALL_RESULT_GUIDE,
    HyMemoryConfig,
    MemoryCapsuleMember,
    MemoryEvolutionStep,
    MemoryTimelineEntry,
)
from pydantic import ValidationError

from app.agent.hy_memory import build_hy_memory_engine
from app.agent.wisp import WispAgentManager
from app.config import Settings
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
from app.tool import build_enriched_hy_memory_tools, validate_tool_definitions
from tests.fakes import FakeChatProvider, make_fake_hy_memory_factory, make_finish_completion, make_tool_call_completion

_RECALL_GUIDE_KEYWORDS = ("当前有效", "演变历程", "推断备注", "适用前提", "原文细节")
_READ_TOOL_PROGRESS = {
    "read_memory_overview": ("recall", "正在回忆长期记忆"),
    "recall_memory": ("recall", "正在回忆相关记忆"),
    "list_memories": ("recall", "正在回忆历史记忆"),
    "list_work_history": ("recall", "正在回忆过往工作记录"),
}
_FORBIDDEN_ENGINEERING_LEAKS = (
    "request_id",
    "elapsed_ms",
    "retrieval_source",
    "lane_rank",
    "agent_work_archive",
    "Memory:",
    "When:",
    "Memory timeline:",
    "timeout talking to working db",
    "req-secret-eng-",
    "hybrid_vdb_graph",
    "emp-recall-a",
)


class _RichFakeHyMemoryClient:
    """按 agent-core@bf7b6e2 HyMemoryEngine 异步契约返回多通道召回与 list_memories 测试载荷。"""

    def __init__(self, search_payload: dict[str, Any], list_payload: dict[str, Any]) -> None:
        self._search_payload = search_payload
        self._list_payload = list_payload
        self.search_calls: list[dict[str, Any]] = []
        self.list_calls: list[dict[str, Any]] = []
        self.closed = False

    async def async_search(self, query: str, **kwargs: Any) -> dict[str, Any]:
        self.search_calls.append({"query": query, **kwargs})
        return self._search_payload

    async def async_list_memories(self, **kwargs: Any) -> dict[str, Any]:
        self.list_calls.append(dict(kwargs))
        return self._list_payload

    async def async_evolve(self, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        return {"status": "ok"}

    async def async_get_user_profile(self, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        return {"profile": {"content": ""}}

    async def async_memory_stats(self, **kwargs: Any) -> dict[str, Any]:
        _ = kwargs
        return {"scenes": {"chat": {"count": 2}, "working": {"count": 2, "facts": 1}}}

    def close(self) -> None:
        self.closed = True


def _sample_recall_payload() -> dict[str, Any]:
    timeline_raw = (
        "Memory timeline:\n"
        "- Memory: 供应商甲报价第一行\n"
        "附注第二行：含税运费已包含\n"
        "\n"
        "附注第三行：账期支持月结三十天\n"
        "  When: 2026-12-27 08:00:00 UTC\n"
        "- Current: 供应商甲初版口头报价\n"
        "补充说明：当时未含运费\n"
        "  When: 2026-12-20 01:00:00 UTC\n"
        "  History:\n"
        "  - 最早询价记录\n"
        "细节：仅电话沟通\n"
        "    When: 2026-12-15 03:30:00 UTC"
    )
    return {
        "memories": [
            {
                "id": "mem-cog-001",
                "scene": "chat",
                "kind": "chat",
                "layer": "l2_fact",
                "owner": "user",
                "score": 0.016,
                "lane_score": 0.91,
                "lane_rank": 1,
                "retrieval_source": "hybrid_vdb_graph",
                "request_id": "req-secret-eng-001",
                "elapsed_ms": 142.8,
                "user_id": "emp-recall-a",
                "workspace_id": "wisp",
                "memory_at": "2026-12-28T06:30:00Z",
                "content": "Memory: 报销单统一由财务周三集中审批。\nWhen: 2026-12-28 06:30:00 UTC",
                "speculate": "可能适用于差旅与采购两类常规报销",
                "meta": {"category": "decision", "tags": ["报销", "审批"]},
                "evolution_chain": [
                    {
                        "content": "报销单统一由财务周三集中审批。",
                        "memory_at": "2026-12-28T06:30:00Z",
                        "layer": "l2_fact",
                    },
                    {
                        "content": "报销单原本每周五下午审批。",
                        "memory_at": "2026-12-10T02:15:00Z",
                        "speculate": "历史旧规备注",
                        "layer": "l2_fact",
                    },
                ],
            },
            {
                "id": "mem-tl-002",
                "scene": "chat",
                "kind": "chat",
                "owner": "user",
                "score": 0.015,
                "lane_score": 0.84,
                "lane_rank": 2,
                "retrieval_source": "hybrid_vdb_graph",
                "request_id": "req-secret-eng-002",
                "elapsed_ms": 88.2,
                "user_id": "emp-recall-a",
                "workspace_id": "wisp",
                "content": timeline_raw,
            },
            {
                "id": "exp-work-003",
                "scene": "working",
                "kind": "experience",
                "via": "fact_link",
                "confidence": 0.88,
                "score": 0.014,
                "lane_score": 0.79,
                "lane_rank": 3,
                "retrieval_source": "working_graph",
                "request_id": "req-secret-eng-003",
                "elapsed_ms": 53.1,
                "user_id": "emp-recall-a",
                "workspace_id": "wisp",
                "source": "agent_work_archive",
                "created_at": "2026-12-26T04:05:00Z",
                "task": "核对供应商月结条款",
                "boundary_envs": "仅限正式库已归档合同",
                "solution": "先查公开合同原件，再核对财务回执",
                "source_fact_ids": ["fact-work-004"],
                "files": ["contract-v2.pdf"],
            },
            {
                "id": "fact-work-004",
                "scene": "working",
                "kind": "fact",
                "score": 0.013,
                "lane_score": 0.72,
                "lane_rank": 4,
                "retrieval_source": "working_fact",
                "request_id": "req-secret-eng-004",
                "elapsed_ms": 41.0,
                "user_id": "emp-recall-a",
                "workspace_id": "wisp",
                "source": "agent_work_archive",
                "created_at": "2026-12-25T10:20:00Z",
                "subject": "财务报销网关",
                "object": "财务报销网关",
                "statement": "灰度超时阈值为 15 秒",
                "details": "timeout_seconds=15\nretry_count=2",
                "fact_chain_summary": "由 10 秒调整为 15 秒",
            },
        ],
        "errors": {
            "working": "timeout talking to working db",
        },
    }


def _sample_list_working_payload() -> dict[str, Any]:
    return {
        "experiences": [
            {
                "id": "exp-list-1",
                "kind": "experience",
                "task": "排查发票抬头不一致",
                "solution": "先核对开票模板再回查付款审批",
                "source": "agent_work_archive",
                "updated_at": "2026-12-28T03:00:00Z",
            },
            {
                "id": "fact-list-2",
                "kind": "fact",
                "statement": "开票税号已于 Q4 更新为新统一信用代码",
                "source": "agent_work_archive",
                "updated_at": "2026-12-27T07:30:00Z",
            },
        ],
        "total": 2,
    }


def _assert_no_schema_titles(node: Any, *, in_properties: bool = False) -> None:
    if isinstance(node, dict):
        if not in_properties:
            assert "title" not in node, f"发现残留 Schema title 元数据：{node!r}"
        for key, value in node.items():
            _assert_no_schema_titles(value, in_properties=(key == "properties"))
    elif isinstance(node, list):
        for item in node:
            _assert_no_schema_titles(item, in_properties=False)


def _find_tool_message_content(messages: list[dict[str, Any]], tool_name: str) -> str:
    call_ids: set[str] = set()
    for msg in messages:
        if msg.get("role") != "assistant":
            continue
        for tc in msg.get("tool_calls") or []:
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
            if fn.get("name") == tool_name and tc.get("id"):
                call_ids.add(str(tc["id"]))
    matches = [
        str(msg.get("content") or "")
        for msg in messages
        if msg.get("role") == "tool" and (msg.get("name") == tool_name or str(msg.get("tool_call_id") or "") in call_ids)
    ]
    assert matches, f"未在发往模型的 messages 中找到 tool={tool_name} 的返回正文"
    return matches[-1]


def _assert_rich_recall_rendered(tool_text: str) -> None:
    expected_snippets = (
        "当前有效",
        "报销单统一由财务周三集中审批。",
        "演变历程",
        "报销单原本每周五下午审批。",
        "原子事实",
        "归属：用户",
        "相关度 0.91",
        "发生于 2026-12-28 14:30",
        "2026-12-10 10:15",
        "推断备注",
        "可能适用于差旅与采购两类常规报销",
        "同系列时间线",
        "供应商甲报价第一行",
        "附注第二行：含税运费已包含",
        "附注第三行：账期支持月结三十天",
        "2026-12-27 16:00",
        "供应商甲初版口头报价",
        "补充说明：当时未含运费",
        "2026-12-20 09:00",
        "2026-12-15 11:30",
        "最早询价记录",
        "细节：仅电话沟通",
        "可复用操作经验",
        "有事实背书",
        "置信度 0.88",
        "适用场景",
        "适用前提",
        "仅限正式库已归档合同",
        "推荐解法",
        "先查公开合同原件，再核对财务回执",
        "记录于 2026-12-26 12:05",
        "历史工作事实",
        "对象：财务报销网关",
        "灰度超时阈值为 15 秒",
        "由 10 秒调整为 15 秒",
        "原文细节",
        "timeout_seconds=15",
        "retry_count=2",
        "记录于 2026-12-25 18:20",
        "历史工作经验通道本次检索暂不可用，以上结果可能不完整。",
    )
    for snippet in expected_snippets:
        assert snippet in tool_text, f"召回渲染正文缺少预期片段 {snippet!r}：\n{tool_text}"
    assert re.search(
        r"供应商甲报价第一行\n\s*附注第二行：含税运费已包含\n\s*\n\s*附注第三行：账期支持月结三十天",
        tool_text,
    ), f"同系列时间线多行/空行正文未无损保留：\n{tool_text}"
    assert re.search(r"timeout_seconds=15\n\s*retry_count=2", tool_text), (
        f"工作事实原文细节换行未保留：\n{tool_text}"
    )
    for leaked in _FORBIDDEN_ENGINEERING_LEAKS:
        assert leaked not in tool_text, f"召回渲染正文泄露了内部/英文壳字段 {leaked!r}：\n{tool_text}"


def _build_manager_env(mysql: MySQLResource, tmp_path: Path, client: _RichFakeHyMemoryClient) -> dict[str, Any]:
    settings = Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            auth_secret_key="t050-hy-memory-regression-secret-32b",
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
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
        hy_memory_client_factory=make_fake_hy_memory_factory(client),  # type: ignore[arg-type]
    )
    manager.start()
    return {"emp_repo": emp_repo, "chat": chat, "manager": manager}


@pytest.mark.asyncio
async def test_hy_memory_exports_and_same_series_timeline_default_false(tmp_path: Path) -> None:
    """验证新增公开导出、strict bool 默认关闭语义与 build_hy_memory_engine 配置透传。"""
    assert isinstance(HY_MEMORY_RECALL_RESULT_GUIDE, str) and HY_MEMORY_RECALL_RESULT_GUIDE.strip()
    for kw in _RECALL_GUIDE_KEYWORDS:
        assert kw in HY_MEMORY_RECALL_RESULT_GUIDE
    assert MemoryEvolutionStep(content="当前规则").content == "当前规则"
    assert MemoryCapsuleMember(content="会话成员").content == "会话成员"
    assert MemoryTimelineEntry(content="时间线条目").content == "时间线条目"

    default_cfg = HyMemoryConfig(storage_dir=tmp_path / "hm")
    assert default_cfg.same_series_timeline_enabled is False

    enabled_cfg = HyMemoryConfig(storage_dir=tmp_path / "hm", same_series_timeline_enabled=True)
    assert enabled_cfg.same_series_timeline_enabled is True

    with pytest.raises(ValidationError):
        HyMemoryConfig(storage_dir=tmp_path / "hm", same_series_timeline_enabled="yes")  # type: ignore[arg-type]

    engine = build_hy_memory_engine(
        HyMemorySettings(
            storage_dir=tmp_path / "hm",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        )
    )
    try:
        assert engine.config.same_series_timeline_enabled is False
        assert engine.build_config_dict()["recall"]["same_series_timeline_enabled"] is False
    finally:
        await engine.close()


@pytest.mark.asyncio
async def test_foreground_and_frozen_avatar_recall_rendering_and_list_memories(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证前台 30 工具与冻结分身 11 工具的 Schema/进度/recall_memory 渲染及 list_memories 工作记忆渲染。"""
    fake_client = _RichFakeHyMemoryClient(
        search_payload=_sample_recall_payload(),
        list_payload=_sample_list_working_payload(),
    )
    env = _build_manager_env(isolated_mysql, tmp_path, fake_client)
    manager: WispAgentManager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        emp = await env["emp_repo"].create(
            employee_id="emp-recall-a",
            display_name="召回验证员",
            auth_subject="sub-recall-a",
            wisp_tree_id="tree-recall-a",
            department="采购部",
            title="专员",
        )

        # 核验 4 个只读记忆工具仍维持 ToolProgress(type="recall", ...)
        scope = manager.get_memory_scope(emp)
        full_tools = {t.name: t for t in build_enriched_hy_memory_tools(scope, preset="full", allow_current_turn_archive=True)}
        for tool_name, expected in _READ_TOOL_PROGRESS.items():
            assert full_tools[tool_name].progress is not None
            assert (full_tools[tool_name].progress.type, full_tools[tool_name].progress.message) == expected

        # 前台个人 Wisp：调用 recall_memory 后核验实际送往模型的 tools 与 role="tool" 正文
        chat.enqueue(
            make_tool_call_completion("recall_memory", {"query": "报销审批与供应商报价", "scope": "all"}),
            make_finish_completion("已核对当前有效的报销审批规则与历史报价。"),
        )
        fg_task = await manager.submit_user_message(emp, message="帮我查一下报销审批规则和供应商报价。")
        await fg_task.result()

        fg_tools = chat.calls[0]["tools"]
        assert fg_tools is not None and len(fg_tools) == 30
        assert "view_artifact_pdf" in {d["function"]["name"] for d in fg_tools}
        validate_tool_definitions(fg_tools)
        for defn in fg_tools:
            if defn["function"]["name"] != "read_inbox_messages":
                _assert_no_schema_titles(defn["function"]["parameters"])
        fg_recall_desc = next(d["function"]["description"] for d in fg_tools if d["function"]["name"] == "recall_memory")
        for kw in _RECALL_GUIDE_KEYWORDS:
            assert kw in fg_recall_desc

        fg_tool_text = _find_tool_message_content(chat.calls[1]["messages"], "recall_memory")
        _assert_rich_recall_rendered(fg_tool_text)

        # 冻结分身：调用 recall_memory 后核验 11 工具视图与相同中文渲染输出
        frozen_call_start = len(chat.calls)
        chat.enqueue(
            make_tool_call_completion("recall_memory", {"query": "报销审批与供应商报价", "scope": "all"}),
            make_finish_completion("冻结分身已完成只读回忆。"),
        )
        await manager.consult_frozen_avatar(emp, question="只读核查报销与供应商历史。")

        fz_tools = chat.calls[frozen_call_start]["tools"]
        assert fz_tools is not None and len(fz_tools) == 11
        assert "view_artifact_pdf" not in {d["function"]["name"] for d in fz_tools}
        validate_tool_definitions(fz_tools)
        for defn in fz_tools:
            if defn["function"]["name"] != "finish_task":
                _assert_no_schema_titles(defn["function"]["parameters"])
        fz_recall_desc = next(d["function"]["description"] for d in fz_tools if d["function"]["name"] == "recall_memory")
        for kw in _RECALL_GUIDE_KEYWORDS:
            assert kw in fz_recall_desc

        fz_tool_text = _find_tool_message_content(chat.calls[frozen_call_start + 1]["messages"], "recall_memory")
        _assert_rich_recall_rendered(fz_tool_text)

        # list_memories(scope="experience")：无 content 键时渲染非空中文正文且不泄露 agent_work_archive
        list_call_start = len(chat.calls)
        chat.enqueue(
            make_tool_call_completion("list_memories", {"scope": "experience"}),
            make_finish_completion("已盘点可复用经验与工作事实。"),
        )
        list_task = await manager.submit_user_message(emp, message="列出我的工作经验记忆。")
        await list_task.result()

        list_tool_text = _find_tool_message_content(chat.calls[list_call_start + 1]["messages"], "list_memories")
        for snippet in (
            "可复用经验",
            "更新于 2026-12-28 11:00",
            "排查发票抬头不一致",
            "先核对开票模板再回查付款审批",
            "工作事实",
            "更新于 2026-12-27 15:30",
            "开票税号已于 Q4 更新为新统一信用代码",
        ):
            assert snippet in list_tool_text, f"list_memories 渲染缺少 {snippet!r}：\n{list_tool_text}"
        assert "agent_work_archive" not in list_tool_text, f"list_memories 泄露内部来源：\n{list_tool_text}"
        assert fake_client.list_calls and fake_client.list_calls[-1]["scene"] == "working"
    finally:
        await manager.close()
