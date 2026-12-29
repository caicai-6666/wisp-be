"""T-026 可复用员工检索子 Agent 端到端回归（真实 AgentRuntime + 单例 CachePool + 隔离 MySQL + FakeChatProvider）。"""

from __future__ import annotations

import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from agent_core import ToolRegistry
from agent_core.core.json_codec import ModelActionRejected
from agent_core.core.tool.cache import CacheScope
from agent_core.core.tool.hooks import ToolHookContext
from agent_core.core.workspace import WorkspacePayload

from app.agent.employee_finder import (
    EmployeeCandidatePool,
    EmployeeFinderRunner,
    EmployeeFinderSubmission,
    EmployeeSearchResultSet,
    FOREGROUND_EMPLOYEE_CACHE_POOL,
    MySQLEmployeeSearchBackend,
    build_employee_finder_sub_tools,
    build_foreground_colleague_search_tools,
)
from app.agent.relay_miner.runtime import RelayMinerService
from app.infrastructure.mysql import MySQLResource
from app.model import EventItemInput, to_mysql_utc_naive
from app.repository.employee import EmployeeRepository
from app.repository.event import EventRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.event import EventService
from app.service.guidance_note import GuidanceNoteService
from app.service.work_note import WorkNoteService
from tests.fakes import (
    FakeChatProvider,
    make_finish_completion,
    make_tool_call_completion,
)
from tests.test_agent_runtime_e2e import _build_env


def _extract_last_tool_text(call: dict[str, Any]) -> str:
    tool_msgs = [str(m.get("content") or "") for m in call["messages"] if m.get("role") == "tool"]
    return tool_msgs[-1] if tool_msgs else ""


def _extract_result_id(text: str) -> str:
    marker = "result_id=`"
    idx = text.index(marker) + len(marker)
    end = text.index("`", idx)
    return text[idx:end]


@pytest.mark.asyncio
async def test_inner_8_tools_composition_and_r1_invalidation(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """覆盖内层 8 原子工具组合、跨主人协作锚点拦截、伪造 ID 拒绝与 R1 二次非法提交撤销。"""
    env = _build_env(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = env["emp_repo"]
    relay_repo: RelayRepository = env["relay_repo"]
    manager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        alice = await emp_repo.create(
            employee_id="ef-alice",
            display_name="林小满",
            auth_subject="sub-ef-alice",
            wisp_tree_id="tree-ef-alice",
            department="研发部",
            title="产品经理",
        )
        bob = await emp_repo.create(
            employee_id="ef-bob",
            display_name="周明远",
            aliases=["老周", "Ming"],
            auth_subject="sub-ef-bob",
            wisp_tree_id="tree-ef-bob",
            department="财务部",
            title="财务经理",
        )
        carol = await emp_repo.create(
            employee_id="ef-carol",
            display_name="周思雨",
            aliases=["小周"],
            auth_subject="sub-ef-carol",
            wisp_tree_id="tree-ef-carol",
            department="研发部",
            title="财务BP",
        )
        dave = await emp_repo.create(
            employee_id="ef-dave",
            display_name="陈海峰",
            auth_subject="sub-ef-dave",
            wisp_tree_id="tree-ef-dave",
            department="财务部",
            title="出纳",
        )
        await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="确认月度预算口径",
        )
        await relay_repo.create_outbound(
            owner_employee_id=carol.employee_id,
            to_employee_id=dave.employee_id,
            intent="notify",
            summary="他人的协作记录",
            no_reply_needed=True,
        )

        backend = MySQLEmployeeSearchBackend(emp_repo, relay_repo)

        # 1. 直接验证前台跨主人锚点拦截与 R1 撤销（parser 拒 null + 执行器拒未知员工 ID）。
        pool = EmployeeCandidatePool((bob.employee_id, carol.employee_id, dave.employee_id))
        submission = EmployeeFinderSubmission()
        sub_tools = build_employee_finder_sub_tools(
            backend=backend,
            pool=pool,
            submission=submission,
            view_mode="foreground_colleague",
            include_inactive=False,
            exclude_employee_id=alice.employee_id,
            owner_employee_id=alice.employee_id,
        )
        assert len(sub_tools) == 8
        reg = ToolRegistry(list(sub_tools))
        ws = WorkspacePayload(
            task_constraints={"task": "ef-test", "supplements": {}},  # type: ignore[arg-type]
            known_information={},
            explored_directions={},
            remaining_directions={},
        )

        cross_res = await reg.execute(
            "list_recent_collaborators",
            reg.entries["list_recent_collaborators"].arguments_model(anchor_employee_id=carol.employee_id),
            hook_context=ToolHookContext(),
        )
        assert cross_res.result.status == "failed"
        assert cross_res.result.failure_mode == "correctable"

        dept_res = await reg.execute(
            "search_by_department",
            reg.entries["search_by_department"].arguments_model(keyword="财务"),
            hook_context=ToolHookContext(),
        )
        alias_res = await reg.execute(
            "search_by_alias",
            reg.entries["search_by_alias"].arguments_model(keyword="ming"),  # 大小写不敏感
            hook_context=ToolHookContext(),
        )
        title_res = await reg.execute(
            "search_by_title",
            reg.entries["search_by_title"].arguments_model(keyword="财务"),
            hook_context=ToolHookContext(),
        )
        collab_res = await reg.execute(
            "list_recent_collaborators",
            reg.entries["list_recent_collaborators"].arguments_model(),
            hook_context=ToolHookContext(),
        )
        assert set(dept_res.result.tool_result["employee_ids"]) == {bob.employee_id, dave.employee_id}
        assert alias_res.result.tool_result["employee_ids"] == [bob.employee_id]
        assert set(title_res.result.tool_result["employee_ids"]) == {bob.employee_id, carol.employee_id}
        assert collab_res.result.tool_result["employee_ids"] == [bob.employee_id]

        # 交集与并集验证
        inter_res = await reg.execute(
            "combine_candidate_scopes",
            reg.entries["combine_candidate_scopes"].arguments_model(
                scope_ids=[dept_res.result.tool_result["scope_id"], title_res.result.tool_result["scope_id"]],
                mode="intersect",
            ),
            hook_context=ToolHookContext(),
        )
        assert inter_res.result.tool_result["employee_ids"] == [bob.employee_id]
        union_res = await reg.execute(
            "combine_candidate_scopes",
            reg.entries["combine_candidate_scopes"].arguments_model(
                scope_ids=[alias_res.result.tool_result["scope_id"], dept_res.result.tool_result["scope_id"]],
                mode="union",
            ),
            hook_context=ToolHookContext(),
        )
        assert set(union_res.result.tool_result["employee_ids"]) == {bob.employee_id, dave.employee_id}

        # 合规提交 -> 伪造 ID 失败撤销 -> 重提合规 -> explanation=null parser 失败撤销 -> 最终合规提交。
        ok_args, _ = reg.prepare(
            "submit_employee_search",
            json.dumps(
                {
                    "scope_id": inter_res.result.tool_result["scope_id"],
                    "ordered_employee_ids": [bob.employee_id],
                    "match_reasons": {bob.employee_id: "财务部别名与近期协作同时命中"},
                    "explanation": "唯一匹配",
                },
                ensure_ascii=False,
            ),
            ws,
        )
        sub_ok = await reg.execute("submit_employee_search", ok_args, hook_context=ToolHookContext())
        assert sub_ok.result.status == "succeeded" and submission.submitted is True

        bad_id_args, _ = reg.prepare(
            "submit_employee_search",
            json.dumps({"ordered_employee_ids": ["fabricated-id"]}),
            ws,
        )
        sub_bad = await reg.execute("submit_employee_search", bad_id_args, hook_context=ToolHookContext())
        assert sub_bad.result.status == "failed" and submission.submitted is False

        sub_re = await reg.execute("submit_employee_search", ok_args, hook_context=ToolHookContext())
        assert sub_re.result.status == "succeeded" and submission.submitted is True

        with pytest.raises(ModelActionRejected):
            reg.prepare("submit_employee_search", '{"explanation": null}', ws)
        assert submission.submitted is False
        assert submission.employee_ids == ()

        # 2. 通过真实 EmployeeFinderRunner 跑通 AgentRuntime 临时会话（list_departments + search_by_department + combine + submit）。
        runner = EmployeeFinderRunner(backend=backend, runtime_getter=manager._require_runtime)
        chat.enqueue(make_tool_call_completion("list_departments", {}))
        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "财务"}))
        chat.enqueue(make_tool_call_completion("list_recent_collaborators", {}))
        chat.enqueue(
            make_tool_call_completion(
                "combine_candidate_scopes",
                {"scope_ids": ["scope-1", "scope-2"], "mode": "intersect"},
            )
        )
        chat.enqueue(
            make_tool_call_completion(
                "submit_employee_search",
                {"scope_id": "scope-3", "explanation": "近期协作过的财务部同事"},
            )
        )
        chat.enqueue(make_finish_completion("已完成检索。"))

        outcome = await runner.run(
            query_description="最近聊过的财务部同事",
            view_mode="foreground_colleague",
            initial_allowed_ids=(bob.employee_id, carol.employee_id, dave.employee_id),
            include_inactive=False,
            exclude_employee_id=alice.employee_id,
            owner_employee_id=alice.employee_id,
        )
        assert outcome.submitted is True
        assert outcome.employee_ids == (bob.employee_id,)
        assert "财务" in outcome.match_reasons[bob.employee_id]
        assert "近期协作" in outcome.match_reasons[bob.employee_id]
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_foreground_outer_progressive_narrowing_pagination_and_zero_hits(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """外层多轮递进收窄：宽搜 >5 人仅返 result_id -> 分页查看 + 越界报错 -> 二次精筛 1~5 人内联预览 -> 零命中无句柄。"""
    env = _build_env(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = env["emp_repo"]
    relay_repo: RelayRepository = env["relay_repo"]
    manager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        alice = await emp_repo.create(
            employee_id="pg-alice",
            display_name="主人甲",
            auth_subject="sub-pg-alice",
            wisp_tree_id="tree-pg-alice",
            department="总经办",
            title="负责人",
        )
        for idx in range(1, 5):
            await emp_repo.create(
                employee_id=f"pg-fin-{idx}",
                display_name=f"财务专员{idx}",
                auth_subject=f"sub-pg-fin-{idx}",
                wisp_tree_id=f"tree-pg-fin-{idx}",
                department="财务部",
                title="会计" if idx <= 2 else "出纳",
            )
        for idx in range(1, 4):
            await emp_repo.create(
                employee_id=f"pg-rd-{idx}",
                display_name=f"研发工程师{idx}",
                auth_subject=f"sub-pg-rd-{idx}",
                wisp_tree_id=f"tree-pg-rd-{idx}",
                department="研发部",
                title="后端工程师",
            )

        # Turn 1: 宽搜全部 7 人（>5），外层不内联候选列表，仅返回 result_id。
        chat.enqueue(make_tool_call_completion("find_colleague_wisp", {"description": "财务部和研发部全部同事"}))
        # Inner calls for Turn 1
        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "财务部"}))  # scope-1 (4)
        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "研发部"}))  # scope-2 (3)
        chat.enqueue(
            make_tool_call_completion(
                "combine_candidate_scopes",
                {"scope_ids": ["scope-1", "scope-2"], "mode": "union"},
            )
        )  # scope-3 (7)
        chat.enqueue(
            make_tool_call_completion(
                "submit_employee_search",
                {"scope_id": "scope-3", "explanation": "财务与研发共 7 人"},
            )
        )
        chat.enqueue(make_finish_completion("已返回 7 人集合"))
        chat.enqueue(make_finish_completion("找到 7 位同事，已保存结果句柄。"))

        t1 = await manager.submit_user_message(alice, message="帮我找财务部和研发部的同事")
        await t1.result()
        outer_after_find1 = _extract_last_tool_text(chat.calls[-1])
        assert "命中 7 人" in outer_after_find1
        assert "财务专员1" not in outer_after_find1  # >5 人严禁全量内联
        assert "view_colleague_candidates" in outer_after_find1
        rid1 = _extract_result_id(outer_after_find1)

        # Turn 2: 分页查看（第 1 页 4 条正常，第 9 页返回 correctable）。
        chat.enqueue(
            make_tool_call_completion(
                "view_colleague_candidates",
                {"result_id": rid1, "page": 1, "page_size": 4},
            )
        )
        chat.enqueue(
            make_tool_call_completion(
                "view_colleague_candidates",
                {"result_id": rid1, "page": 9, "page_size": 4},
            )
        )
        chat.enqueue(make_finish_completion("已完成分页查看"))
        t2 = await manager.submit_user_message(alice, message="看看第一页")
        await t2.result()
        page_call_text = _extract_last_tool_text(chat.calls[-2])
        assert "第 1/2 页，当前有效共 7 人" in page_call_text
        oor_call_text = _extract_last_tool_text(chat.calls[-1])
        assert "页码超出范围" in oor_call_text

        # Turn 3: 携带 result_id 二次精筛为 2 名会计（1~5 人），内联预览 + 生成新 result_id + 多候选提示。
        chat.enqueue(
            make_tool_call_completion(
                "find_colleague_wisp",
                {"description": "里面的会计岗位", "result_id": rid1},
            )
        )
        chat.enqueue(make_tool_call_completion("search_by_title", {"keyword": "会计"}))  # scope-1 (2)
        chat.enqueue(
            make_tool_call_completion(
                "submit_employee_search",
                {"scope_id": "scope-1", "explanation": "财务部会计 2 人"},
            )
        )
        chat.enqueue(make_finish_completion("精筛完成"))
        chat.enqueue(make_finish_completion("共有 2 位会计候选，请确认接收人。"))

        t3 = await manager.submit_user_message(alice, message="只看其中的会计")
        await t3.result()
        outer_after_find2 = _extract_last_tool_text(chat.calls[-1])
        assert "命中 2 人" in outer_after_find2
        assert "财务专员1" in outer_after_find2 and "财务专员2" in outer_after_find2
        assert "请先向主人确认具体接收人" in outer_after_find2
        rid2 = _extract_result_id(outer_after_find2)
        assert rid2 != rid1

        # Turn 4: 零命中不生成 result_id。
        chat.enqueue(make_tool_call_completion("find_colleague_wisp", {"description": "不存在的火星部"}))
        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "火星部"}))
        chat.enqueue(
            make_tool_call_completion(
                "submit_employee_search",
                {"ordered_employee_ids": [], "explanation": "无此部门"},
            )
        )
        chat.enqueue(make_finish_completion("空提交"))
        chat.enqueue(make_finish_completion("未找到匹配同事。"))

        t4 = await manager.submit_user_message(alice, message="找火星部的同事")
        await t4.result()
        outer_zero = _extract_last_tool_text(chat.calls[-1])
        assert "未生成 result_id" in outer_zero
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_monotonic_subset_live_reread_cross_session_isolation_and_eviction(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """父结果集员工中途停用实时剔除、全员失活返回 0 绝不退回全库、跨员工会话强隔离与 LRU 驱逐失效。"""
    env = _build_env(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = env["emp_repo"]
    relay_repo: RelayRepository = env["relay_repo"]
    manager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        alice = await emp_repo.create(
            employee_id="iso-alice",
            display_name="隔离甲",
            auth_subject="sub-iso-alice",
            wisp_tree_id="tree-iso-alice",
            department="研发部",
        )
        bob = await emp_repo.create(
            employee_id="iso-bob",
            display_name="隔离乙",
            auth_subject="sub-iso-bob",
            wisp_tree_id="tree-iso-bob",
            department="研发部",
        )
        c1 = await emp_repo.create(
            employee_id="iso-c1",
            display_name="法务甲",
            auth_subject="sub-iso-c1",
            wisp_tree_id="tree-iso-c1",
            department="法务部",
        )
        c2 = await emp_repo.create(
            employee_id="iso-c2",
            display_name="法务乙",
            auth_subject="sub-iso-c2",
            wisp_tree_id="tree-iso-c2",
            department="法务部",
        )

        # Alice 查得 [c1, c2] -> rid_a
        chat.enqueue(make_tool_call_completion("find_colleague_wisp", {"description": "法务部"}))
        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "法务部"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("完成"))
        chat.enqueue(make_finish_completion("找到两位法务"))
        t1 = await manager.submit_user_message(alice, message="找法务部")
        await t1.result()
        rid_a = _extract_result_id(_extract_last_tool_text(chat.calls[-1]))

        # Bob 跨会话读取 Alice 的 rid_a -> 必须返回失效错误。
        chat.enqueue(make_tool_call_completion("view_colleague_candidates", {"result_id": rid_a, "page": 1}))
        chat.enqueue(make_finish_completion("句柄不可跨会话访问"))
        tb = await manager.submit_user_message(bob, message="看看同事列表")
        await tb.result()
        bob_text = _extract_last_tool_text(chat.calls[-1])
        assert "不存在、已淘汰失效或不属于当前会话" in bob_text

        # 中途将 c1 设为 inactive：Alice 翻页实时剔除 c1，仅剩 c2。
        await emp_repo.update_status(employee_id=c1.employee_id, status="inactive")
        chat.enqueue(make_tool_call_completion("view_colleague_candidates", {"result_id": rid_a, "page": 1}))
        chat.enqueue(make_finish_completion("仅剩法务乙"))
        t2 = await manager.submit_user_message(alice, message="再看刚才结果")
        await t2.result()
        live_page_text = _extract_last_tool_text(chat.calls[-1])
        assert "法务甲" not in live_page_text
        assert "法务乙" in live_page_text
        assert "当前有效共 1 人" in live_page_text

        # 再将 c2 也设为 inactive：传 rid_a 二次精筛必须直接返回 0 且绝不退回全库（bob 仍 active）。
        await emp_repo.update_status(employee_id=c2.employee_id, status="inactive")
        chat.enqueue(
            make_tool_call_completion(
                "find_colleague_wisp",
                {"description": "再查任意同事", "result_id": rid_a},
            )
        )
        chat.enqueue(make_finish_completion("已无在职同事"))
        calls_before = len(chat.calls)
        t3 = await manager.submit_user_message(alice, message="继续在刚才范围里找")
        await t3.result()
        assert len(chat.calls) == calls_before + 2  # 未拉起内层子 Agent，未退回全库！
        empty_text = _extract_last_tool_text(chat.calls[-1])
        assert "未生成 result_id" in empty_text
        assert "隔离乙" not in empty_text

        # LRU 驱逐失效校验（capacity=16，写入第 17 条自动置 closed=True）。
        scope = CacheScope("session")
        store = scope.store_for(FOREGROUND_EMPLOYEE_CACHE_POOL)
        first_entry = EmployeeSearchResultSet(
            result_id="emp-query:0",
            employee_ids=(bob.employee_id,),
            match_reasons={},
            explanation="",
            include_inactive=False,
            view_mode="foreground_colleague",
        )
        store.put(first_entry.result_id, first_entry)
        for idx in range(1, 17):
            store.put(
                f"emp-query:{idx}",
                EmployeeSearchResultSet(
                    result_id=f"emp-query:{idx}",
                    employee_ids=(bob.employee_id,),
                    match_reasons={},
                    explanation="",
                    include_inactive=False,
                    view_mode="foreground_colleague",
                ),
            )
        assert first_entry.closed is True
        assert store.get("emp-query:0") is None

        # 空白入参守卫校验：description / result_id / anchor_employee_id 均须返回 correctable（禁静默放宽或 AssertionError）。
        fg_backend = MySQLEmployeeSearchBackend(emp_repo, relay_repo)
        fg_runner = EmployeeFinderRunner(backend=fg_backend, runtime_getter=manager._require_runtime)
        fg_search, fg_view = build_foreground_colleague_search_tools(
            owner_employee_id=alice.employee_id,
            runner=fg_runner,
        )
        fg_reg = ToolRegistry([fg_search, fg_view])
        fg_cache = CacheScope("session")
        calls_before_ws = len(chat.calls)

        ws_desc = await fg_reg.execute(
            "find_colleague_wisp",
            fg_reg.entries["find_colleague_wisp"].arguments_model(description="   "),
            hook_context=ToolHookContext(),
            session_cache=fg_cache,
        )
        assert ws_desc.result.status == "failed"
        assert ws_desc.result.failure_mode == "correctable"
        assert ws_desc.result.tool_result["code"] == "invalid_description"
        assert len(chat.calls) == calls_before_ws

        ws_rid = await fg_reg.execute(
            "find_colleague_wisp",
            fg_reg.entries["find_colleague_wisp"].arguments_model(description="财务部", result_id="   "),
            hook_context=ToolHookContext(),
            session_cache=fg_cache,
        )
        assert ws_rid.result.status == "failed"
        assert ws_rid.result.failure_mode == "correctable"
        assert ws_rid.result.tool_result["code"] == "invalid_result_id"
        assert len(chat.calls) == calls_before_ws

        ws_view = await fg_reg.execute(
            "view_colleague_candidates",
            fg_reg.entries["view_colleague_candidates"].arguments_model(result_id="   "),
            hook_context=ToolHookContext(),
            session_cache=fg_cache,
        )
        assert ws_view.result.status == "failed"
        assert ws_view.result.failure_mode == "correctable"
        assert ws_view.result.tool_result["code"] == "invalid_result_id"

        sub_ws_pool = EmployeeCandidatePool((bob.employee_id,))
        sub_ws_reg = ToolRegistry(
            list(
                build_employee_finder_sub_tools(
                    backend=fg_backend,
                    pool=sub_ws_pool,
                    submission=EmployeeFinderSubmission(),
                    view_mode="backstage_company",
                    include_inactive=False,
                    default_anchor_employee_id=alice.employee_id,
                )
            )
        )
        ws_anchor = await sub_ws_reg.execute(
            "list_recent_collaborators",
            sub_ws_reg.entries["list_recent_collaborators"].arguments_model(anchor_employee_id="   "),
            hook_context=ToolHookContext(),
        )
        assert ws_anchor.result.status == "failed"
        assert ws_anchor.result.failure_mode == "correctable"
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_backstage_stage2_search_employees_inactive_cutoff_and_t022_guards(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """后台 Stage 2：include_inactive 查离职人员、父集不放宽、cutoff_at 限制近期协作、status 展示与 T-022 防线全绿。"""
    env = _build_env(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = env["emp_repo"]
    relay_repo: RelayRepository = env["relay_repo"]
    note_repo = WorkNoteRepository(isolated_mysql)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    event_repo = EventRepository(isolated_mysql)
    work_note_svc = WorkNoteService(note_repo, data_dir=tmp_path / "data")
    artifact_svc = env["artifact_svc"]
    guide_svc = GuidanceNoteService(guide_repo)
    event_svc = EventService(event_repo)
    manager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        alice = await emp_repo.create(
            employee_id="s2-alice",
            display_name="发起人",
            auth_subject="sub-s2-alice",
            wisp_tree_id="tree-s2-alice",
            department="研发部",
        )
        early_col = await emp_repo.create(
            employee_id="s2-early",
            display_name="早协作同事",
            auth_subject="sub-s2-early",
            wisp_tree_id="tree-s2-early",
            department="研发部",
        )
        late_col = await emp_repo.create(
            employee_id="s2-late",
            display_name="晚协作同事",
            auth_subject="sub-s2-late",
            wisp_tree_id="tree-s2-late",
            department="研发部",
        )
        fin_old = await emp_repo.create(
            employee_id="s2-old-zhou",
            display_name="周建国",
            aliases=["老周"],
            auth_subject="sub-s2-old-zhou",
            wisp_tree_id="tree-s2-old-zhou",
            department="财务部",
            title="原财务总监",
            status="inactive",
        )

        base_time = datetime(2026, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
        cutoff_at = base_time + timedelta(hours=1)
        r_early = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=early_col.employee_id,
            intent="ask",
            summary="边界前核对",
        )
        r_late = await relay_repo.create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=late_col.employee_id,
            intent="ask",
            summary="边界后新增",
        )
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_relays SET created_at = %s WHERE relay_id = %s",
                (to_mysql_utc_naive(base_time), r_early.relay_id),
            )
            await cur.execute(
                "UPDATE wisp_relays SET created_at = %s WHERE relay_id = %s",
                (to_mysql_utc_naive(cutoff_at + timedelta(hours=2)), r_late.relay_id),
            )

        secret_text = "机密口令甲乙"
        uploaded = await artifact_svc.upload_artifact(
            alice.employee_id,
            filename="secret.txt",
            content_bytes=secret_text.encode("utf-8"),
            mime_type="text/plain",
        )
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_artifacts SET created_at = %s WHERE artifact_id = %s",
                (to_mysql_utc_naive(base_time), uploaded.artifact.artifact_id),
            )

        commit = await event_svc.create_event(
            title="财务核对事件",
            summary="核对历史审批链",
            items=[EventItemInput(relay_id=r_early.relay_id, role_in_event="root_seed", hop_order=0)],
            status="open",
            stage2_status="pending",
            creation_idempotency_key=f"test-ef-s2-{uuid.uuid4()}",
        )

        miner = RelayMinerService(
            wisp_manager=manager,
            employee_repo=emp_repo,
            relay_repo=relay_repo,
            work_note_service=work_note_svc,
            artifact_service=artifact_svc,
            guidance_service=guide_svc,
            event_service=event_svc,
        )

        # 使用 ScriptHandler 按工具视图严格区分「冻结分身 / Stage 2 外层 / 检索子 Agent」，不硬编码员工 ID。
        discovered: dict[str, str] = {}
        stage2_outer_feedbacks: list[str] = []

        def _tool_names(tools: list[dict[str, Any]] | None) -> set[str]:
            return {t["function"]["name"] for t in (tools or [])}

        def _stage2_step_consult(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            return make_tool_call_completion(
                "consult_employee_avatar",
                {"employee_id": alice.employee_id, "question": "当时财务审批是谁拍板的？"},
            )

        def _avatar_oral_clue(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "read_owner_work_notes" in _tool_names(tools)
            return make_finish_completion("当时是财务部老周拍板的，好像已经离职了，我不记得他的系统员工号。")

        def _stage2_after_avatar_search_active(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            last_tool = _extract_last_tool_text({"messages": messages})
            stage2_outer_feedbacks.append(last_tool)
            assert "财务部老周" in last_tool
            assert fin_old.employee_id not in last_tool
            return make_tool_call_completion(
                "search_employees",
                {"description": "财务部老周", "include_inactive": False},
            )

        def _stage2_after_zero_search_inactive(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            last_tool = _extract_last_tool_text({"messages": messages})
            stage2_outer_feedbacks.append(last_tool)
            assert "未找到符合条件的员工（未生成 result_id）" in last_tool
            return make_tool_call_completion(
                "search_employees",
                {"description": "财务部老周", "include_inactive": True},
            )

        def _stage2_after_inactive_search_collab(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            last_tool = _extract_last_tool_text({"messages": messages})
            stage2_outer_feedbacks.append(last_tool)
            assert "状态：inactive" in last_tool
            assert "result_id=`" in last_tool
            match = re.search(r"ID：`([^`]+)`", last_tool)
            assert match is not None, f"Stage 2 外层回执缺少员工 ID：{last_tool}"
            discovered["employee_id"] = match.group(1)
            assert discovered["employee_id"] == fin_old.employee_id
            return make_tool_call_completion(
                "search_employees",
                {"description": "近期协作人", "include_inactive": False},
            )

        def _stage2_after_collab_read_secret(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            last_tool = _extract_last_tool_text({"messages": messages})
            stage2_outer_feedbacks.append(last_tool)
            assert "早协作同事" in last_tool
            assert "晚协作同事" not in last_tool
            return make_tool_call_completion(
                "read_employee_artifact_chunk",
                {"employee_id": alice.employee_id, "artifact_id": uploaded.artifact.artifact_id},
            )

        def _stage2_submit_first_valid(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            return make_tool_call_completion(
                "submit_stage2_findings",
                {"summary": "首版脱敏", "participants": [{"employee_id": discovered["employee_id"], "role": "历史审批人"}]},
            )

        def _stage2_submit_unknown_id(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            return make_tool_call_completion(
                "submit_stage2_findings",
                {"summary": "含未知员工", "participants": [{"employee_id": "ghost-id"}]},
            )

        def _stage2_submit_secret(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            last_tool = _extract_last_tool_text({"messages": messages})
            stage2_outer_feedbacks.append(last_tool)
            assert "未知员工 ID" in last_tool
            return make_tool_call_completion(
                "submit_stage2_findings",
                {"summary": f"泄露 {secret_text}", "participants": [{"employee_id": discovered["employee_id"]}]},
            )

        def _stage2_submit_final_valid(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, _idx: int):
            assert "submit_stage2_findings" in _tool_names(tools)
            last_tool = _extract_last_tool_text({"messages": messages})
            stage2_outer_feedbacks.append(last_tool)
            assert secret_text not in last_tool
            return make_tool_call_completion(
                "submit_stage2_findings",
                {
                    "summary": "已核实历史审批人为财务部离职员工，不含敏感原文。",
                    "participants": [{"employee_id": discovered["employee_id"], "role": "历史审批人"}],
                },
            )

        # 脚本严格遵循：consult_employee_avatar -> 仅口头线索 -> search_employees(active=0) -> search_employees(inactive=1) -> 协作人 -> T-022 防线 -> 提交真实检索所得 ID。
        chat.enqueue(_stage2_step_consult)
        chat.enqueue(_avatar_oral_clue)
        chat.enqueue(_stage2_after_avatar_search_active)
        chat.enqueue(make_tool_call_completion("search_by_alias", {"keyword": "老周"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"ordered_employee_ids": []}))
        chat.enqueue(make_finish_completion("无在职老周"))
        chat.enqueue(_stage2_after_zero_search_inactive)
        chat.enqueue(make_tool_call_completion("search_by_alias", {"keyword": "老周"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("命中离职老周"))
        chat.enqueue(_stage2_after_inactive_search_collab)
        chat.enqueue(make_tool_call_completion("list_recent_collaborators", {}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("边界内协作人完成"))
        chat.enqueue(_stage2_after_collab_read_secret)
        chat.enqueue(_stage2_submit_first_valid)
        chat.enqueue(_stage2_submit_unknown_id)
        chat.enqueue(_stage2_submit_secret)
        chat.enqueue(_stage2_submit_final_valid)
        chat.enqueue(make_finish_completion("Stage 2 完成。"))

        sub = await miner._run_stage2_investigator(
            run_id="ef-s2-run",
            event=commit.event,
            focus_questions=("核实历史审批环节涉及的关键人物及真实身份。",),
            dry_run=True,
            cutoff_at=cutoff_at,
        )
        assert sub.submitted is True
        assert discovered["employee_id"] == fin_old.employee_id
        assert sub.findings["participants"][0]["employee_id"] == discovered["employee_id"]
        assert secret_text not in sub.summary
        assert len(stage2_outer_feedbacks) == 6

        # 额外验证后台父结果集 include_inactive=False 严禁被子查询放宽，且 view_employee_candidates 实时显示 status。
        from app.agent.employee_finder import build_backstage_employee_search_tools

        backend = MySQLEmployeeSearchBackend(emp_repo, relay_repo)
        runner = EmployeeFinderRunner(backend=backend, runtime_getter=manager._require_runtime)
        bs_search, bs_view = build_backstage_employee_search_tools(
            runner=runner,
            default_anchor_employee_id=alice.employee_id,
            cutoff_at=cutoff_at,
        )
        bs_reg = ToolRegistry([bs_search, bs_view])
        bs_cache = CacheScope("session")

        # 1) 父查询 include_inactive=True 命中离职 fin_old -> view_employee_candidates 显示 status=inactive。
        chat.enqueue(make_tool_call_completion("search_by_alias", {"keyword": "老周"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("done"))
        res_inact = await bs_reg.execute(
            "search_employees",
            bs_reg.entries["search_employees"].arguments_model(description="老周", include_inactive=True),
            hook_context=ToolHookContext(),
            session_cache=bs_cache,
        )
        assert res_inact.result.status == "succeeded"
        if res_inact.after_commit is not None:
            res_inact.after_commit()
        rid_inact = str(res_inact.result.tool_result["result_id"])
        res_view = await bs_reg.execute(
            "view_employee_candidates",
            bs_reg.entries["view_employee_candidates"].arguments_model(result_id=rid_inact, page=1, page_size=5),
            hook_context=ToolHookContext(),
            session_cache=bs_cache,
        )
        assert res_view.result.status == "succeeded"
        assert res_view.result.tool_result["items"][0]["status"] == "inactive"
        assert "状态：inactive" in (res_view.result.content.text or "")

        # 2) 父查询 include_inactive=False 得到仅在职结果集 -> 再带 result_id 传 include_inactive=True 绝不能放宽至离职人员。
        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "研发部"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("done"))
        res_act = await bs_reg.execute(
            "search_employees",
            bs_reg.entries["search_employees"].arguments_model(description="研发部", include_inactive=False),
            hook_context=ToolHookContext(),
            session_cache=bs_cache,
        )
        assert res_act.result.status == "succeeded"
        if res_act.after_commit is not None:
            res_act.after_commit()
        rid_act = str(res_act.result.tool_result["result_id"])

        chat.enqueue(make_tool_call_completion("search_by_alias", {"keyword": "老周"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("done"))
        res_widen = await bs_reg.execute(
            "search_employees",
            bs_reg.entries["search_employees"].arguments_model(
                description="尝试放宽查离职老周",
                result_id=rid_act,
                include_inactive=True,
            ),
            hook_context=ToolHookContext(),
            session_cache=bs_cache,
        )
        assert res_widen.result.status == "succeeded"
        assert res_widen.result.tool_result["count"] == 0
        assert res_widen.result.tool_result["result_id"] is None
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_over_500_employees_full_retention_narrowing_and_pagination(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 回归：501 名同条件员工宽搜绝不静默截断，末位 person-0500 在四类检索/组合/分页/精筛中完整保留。"""
    env = _build_env(isolated_mysql, tmp_path)
    emp_repo: EmployeeRepository = env["emp_repo"]
    relay_repo: RelayRepository = env["relay_repo"]
    manager = env["manager"]
    chat: FakeChatProvider = env["chat"]
    try:
        owner = await emp_repo.create(
            employee_id="owner-501",
            display_name="检索发起人",
            auth_subject="sub-owner-501",
            wisp_tree_id="tree-owner-501",
            department="总经办",
            title="负责人",
        )
        person_ids = [f"person-{i:04d}" for i in range(501)]
        rows = [
            (
                pid,
                pid,
                json.dumps(["同事"], ensure_ascii=False),
                "技术部",
                "工程师",
                f"sub-{pid}",
                f"tree-{pid}",
                0,
                "active",
            )
            for pid in person_ids
        ]
        async with isolated_mysql.transaction() as cur:
            await cur.executemany(
                "INSERT INTO wisp_employees ("
                "employee_id, display_name, aliases_json, department, title, "
                "auth_subject, wisp_tree_id, voice_dnd, status, created_at, updated_at"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                rows,
            )

        # 显式 limit 兼容校验：仓储层显式传 limit=5 仍只返回 5 条。
        explicit_limited = await emp_repo.search_by_name("person", exclude_employee_id=owner.employee_id, limit=5)
        assert len(explicit_limited) == 5

        backend = MySQLEmployeeSearchBackend(emp_repo, relay_repo)
        pool = EmployeeCandidatePool(person_ids)
        submission = EmployeeFinderSubmission()
        sub_reg = ToolRegistry(
            list(
                build_employee_finder_sub_tools(
                    backend=backend,
                    pool=pool,
                    submission=submission,
                    view_mode="foreground_colleague",
                    include_inactive=False,
                    exclude_employee_id=owner.employee_id,
                    owner_employee_id=owner.employee_id,
                )
            )
        )

        # 1. 部门统计=501；4 类宽搜均保留全部 501 人（含 person-0500）且预览有界为前 10 人。
        dept_stat = await sub_reg.execute(
            "list_departments",
            sub_reg.entries["list_departments"].arguments_model(),
            hook_context=ToolHookContext(),
        )
        assert dept_stat.result.tool_result["departments"] == [{"department": "技术部", "count": 501}]

        wide_specs = (
            ("search_by_department", {"keyword": "技术部"}),
            ("search_by_name", {"keyword": "person"}),
            ("search_by_alias", {"keyword": "同事"}),
            ("search_by_title", {"keyword": "工程师"}),
        )
        scope_ids: list[str] = []
        for tool_name, kwargs in wide_specs:
            res = await sub_reg.execute(
                tool_name,
                sub_reg.entries[tool_name].arguments_model(**kwargs),
                hook_context=ToolHookContext(),
            )
            assert res.result.status == "succeeded"
            assert res.result.tool_result["count"] == 501
            assert "person-0500" in res.result.tool_result["employee_ids"]
            assert len(res.result.tool_result["preview_lines"]) == 11  # 10 条预览 + 1 条提示行
            assert "已预览前 10 人" in (res.result.content.text or "")
            assert "命中 501 人" in (res.result.content.text or "")
            sid = str(res.result.tool_result["scope_id"])
            scope_ids.append(sid)

            # 在各宽搜 scope_id 内继续精筛末位员工 person-0500 必须命中 1 人。
            narrow = await sub_reg.execute(
                "search_by_name",
                sub_reg.entries["search_by_name"].arguments_model(keyword="person-0500", scope_id=sid),
                hook_context=ToolHookContext(),
            )
            assert narrow.result.status == "succeeded"
            assert narrow.result.tool_result["count"] == 1
            assert narrow.result.tool_result["employee_ids"] == ["person-0500"]

        # 2. 交集组合两个 501 集合仍保留全部 501 人（含 person-0500）。
        inter = await sub_reg.execute(
            "combine_candidate_scopes",
            sub_reg.entries["combine_candidate_scopes"].arguments_model(
                scope_ids=[scope_ids[0], scope_ids[1]],
                mode="intersect",
            ),
            hook_context=ToolHookContext(),
        )
        assert inter.result.status == "succeeded"
        assert inter.result.tool_result["count"] == 501
        assert "person-0500" in inter.result.tool_result["employee_ids"]

        # 3. 经真实外层 find_colleague_wisp 整集提交（scope_id + ordered_employee_ids=[]）-> 翻第 26 页 -> 二次精筛末位。
        runner = EmployeeFinderRunner(backend=backend, runtime_getter=manager._require_runtime)
        fg_search, fg_view = build_foreground_colleague_search_tools(
            owner_employee_id=owner.employee_id,
            runner=runner,
        )
        fg_reg = ToolRegistry([fg_search, fg_view])
        fg_cache = CacheScope("session")

        chat.enqueue(make_tool_call_completion("search_by_department", {"keyword": "技术部"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1", "ordered_employee_ids": []}))
        chat.enqueue(make_finish_completion("整集提交 501 人"))
        res_outer = await fg_reg.execute(
            "find_colleague_wisp",
            fg_reg.entries["find_colleague_wisp"].arguments_model(description="技术部全员"),
            hook_context=ToolHookContext(),
            session_cache=fg_cache,
        )
        assert res_outer.result.status == "succeeded"
        assert res_outer.result.tool_result["count"] == 501
        assert res_outer.result.tool_result["candidates"] == []
        if res_outer.after_commit is not None:
            res_outer.after_commit()
        rid_501 = str(res_outer.result.tool_result["result_id"])

        res_last_page = await fg_reg.execute(
            "view_colleague_candidates",
            fg_reg.entries["view_colleague_candidates"].arguments_model(result_id=rid_501, page=26, page_size=20),
            hook_context=ToolHookContext(),
            session_cache=fg_cache,
        )
        assert res_last_page.result.status == "succeeded"
        assert res_last_page.result.tool_result["total_count"] == 501
        assert res_last_page.result.tool_result["total_pages"] == 26
        assert [it["employee_id"] for it in res_last_page.result.tool_result["items"]] == ["person-0500"]

        chat.enqueue(make_tool_call_completion("search_by_name", {"keyword": "person-0500"}))
        chat.enqueue(make_tool_call_completion("submit_employee_search", {"scope_id": "scope-1"}))
        chat.enqueue(make_finish_completion("精筛末位"))
        res_tail = await fg_reg.execute(
            "find_colleague_wisp",
            fg_reg.entries["find_colleague_wisp"].arguments_model(description="person-0500", result_id=rid_501),
            hook_context=ToolHookContext(),
            session_cache=fg_cache,
        )
        assert res_tail.result.status == "succeeded"
        assert res_tail.result.tool_result["count"] == 1
        assert [c["employee_id"] for c in res_tail.result.tool_result["candidates"]] == ["person-0500"]
    finally:
        await manager.close()
