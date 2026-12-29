"""外层双工具构建器：前台（find_colleague_wisp / view_colleague_candidates）与后台（search_employees / view_employee_candidates）。"""

from __future__ import annotations

import math
from collections.abc import Callable
from datetime import datetime
from typing import Any

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.cache import CachePool, current_tool_cache
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS, ToolProgress
from pydantic import BaseModel, ConfigDict, Field

from app.model import EmployeeRecord, new_uuid_v4
from app.service.errors import InvalidInputError
from app.tool.common import (
    build_tool_guidance,
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

from .models import EmployeeSearchBackend, EmployeeSearchResultSet, EmployeeSearchViewMode
from .pool import BACKSTAGE_EMPLOYEE_CACHE_POOL, FOREGROUND_EMPLOYEE_CACHE_POOL
from .runner import EmployeeFinderRunner, HeartbeatFn


class FindColleagueWispArguments(BaseModel):
    """当你需要按描述查找在职同事时，使用这个工具。返回句柄 result_id 与人数（1~5 人附预览，超 5 人分页或精筛）；唯一且确认后可发消息，多候选先确认，零命中无句柄，禁编造 ID。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    description: str = Field(
        min_length=1,
        max_length=500,
        description="同事线索，如姓名、别名、部门、岗位或近期协作描述。",
    )
    result_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选父结果句柄（取自上次 find_colleague_wisp），仅在其内收窄；新查省略或 null。",
    )


class ViewColleagueCandidatesArguments(BaseModel):
    """当你需要分页查看在职同事候选时，使用这个工具。实时回读状态并返回当页姓名、部门、岗位、原因与 ID；需精筛再带 result_id 查，多候选先确认，失效需重查。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    result_id: str = Field(
        min_length=1,
        max_length=64,
        description="上次 find_colleague_wisp 返回的结果句柄。",
    )
    page: int = Field(
        default=1,
        ge=1,
        description="页码，从 1 开始。",
    )
    page_size: int = Field(
        default=10,
        ge=1,
        le=20,
        description="每页条数（1~20，默认 10）。",
    )


class SearchEmployeesArguments(BaseModel):
    """当你需要把分身或记录中提及的姓名、别名、部门描述核实为真实员工 ID 时，使用这个工具。返回 result_id 与人数（1~5 人附内联预览，超 5 人调 view_employee_candidates 分页或继续传 result_id 精筛）；查历史离职人员可置 include_inactive=true。零命中不生成句柄，严禁编造 ID。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    description: str = Field(
        min_length=1,
        max_length=500,
        description="待核实员工的自然语言线索，如\"财务部老周\"。",
    )
    result_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选父结果句柄，取自前次 search_employees；仅在其范围内收窄，新查省略或 null。",
    )
    include_inactive: bool = Field(
        default=False,
        description="true 含历史离职或停用人员/false 仅在职（默认）；在父句柄内收窄时不放宽父范围。",
    )


class ViewEmployeeCandidatesArguments(BaseModel):
    """当你需要分页查看 search_employees 缓存的员工候选详情与实时状态时，使用这个工具。每次按最新状态回读并返回姓名、部门、岗位、状态、命中原因与真实员工 ID；随后可按在职状态决定是否问询分身或填写结论，仅接受有效 result_id。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    result_id: str = Field(
        min_length=1,
        max_length=64,
        description="前次 search_employees 返回的结果句柄。",
    )
    page: int = Field(
        default=1,
        ge=1,
        description="页码，从 1 开始。",
    )
    page_size: int = Field(
        default=10,
        ge=1,
        le=20,
        description="每页条数（1~20，默认 10）。",
    )


def _format_candidate_dict(
    rec: EmployeeRecord,
    reason: str,
    *,
    show_status: bool,
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "employee_id": rec.employee_id,
        "display_name": rec.display_name,
        "department": rec.department,
        "title": rec.title,
        "match_reason": reason,
    }
    if show_status:
        item["status"] = rec.status
    return item


def _format_candidate_line(idx: int, item: dict[str, Any], *, show_status: bool) -> str:
    status_part = f" | 状态：{item.get('status')}" if show_status else ""
    reason = sanitize_inline(str(item.get("match_reason") or ""), max_len=60)
    reason_part = f" | 匹配：{reason}" if reason else ""
    return (
        f"{idx}. {sanitize_inline(str(item.get('display_name') or ''))} "
        f"| 部门：{sanitize_inline(str(item.get('department') or '未设'))} "
        f"| 岗位：{sanitize_inline(str(item.get('title') or '未设'))}"
        f"{status_part}{reason_part} | ID：`{item.get('employee_id')}`"
    )


def _render_outer_search_feedback(
    *,
    title: str,
    view_tool_name: str,
    search_tool_name: str,
    show_status: bool,
    ambiguity_hint: str | None,
):
    def _render(_args: BaseModel, execution: ToolExecution, _ctx: object) -> ToolExecution:
        if execution.result.status != "succeeded":
            return render_error_feedback(title, execution)
        data = execution.result.tool_result
        count = int(data.get("count") or 0)
        rid = data.get("result_id")
        explanation = sanitize_inline(str(data.get("explanation") or ""), max_len=200)
        if count == 0:
            extra = f"\n- 说明：{explanation}" if explanation else ""
            return with_feedback(
                execution,
                f"### {title}\n- 未找到符合条件的员工（未生成 result_id）。{extra}",
            )
        candidates = data.get("candidates") or []
        lines = [f"### {title}（命中 {count} 人，result_id=`{rid}`）"]
        if explanation:
            lines.append(f"- 说明：{explanation}")
        if ambiguity_hint and data.get("is_ambiguous"):
            lines.append(f"- 提示：{ambiguity_hint}")
        if candidates:
            for idx, item in enumerate(candidates, 1):
                if isinstance(item, dict):
                    lines.append(_format_candidate_line(idx, item, show_status=show_status))
        else:
            lines.append(
                f"- 候选较多（超过 {data.get('inline_threshold', 5)} 人），请调用 `{view_tool_name}(result_id=\"{rid}\", page=1)` 分页查看，或带 `result_id` 再调用 `{search_tool_name}` 精筛。"
            )
        return with_feedback(execution, "\n".join(lines))

    return _render


def _render_outer_view_feedback(*, title: str, show_status: bool):
    def _render(_args: BaseModel, execution: ToolExecution, _ctx: object) -> ToolExecution:
        if execution.result.status != "succeeded":
            return render_error_feedback(title, execution)
        data = execution.result.tool_result
        total = int(data.get("total_count") or 0)
        items = data.get("items") or []
        if total == 0 or not items:
            return with_feedback(
                execution,
                f"### {title}\n- 当前结果集内已无符合条件的员工记录，如需扩大范围请重新发起检索。",
            )
        page = int(data.get("page") or 1)
        total_pages = int(data.get("total_pages") or 1)
        lines = [f"### {title}（第 {page}/{total_pages} 页，当前有效共 {total} 人）"]
        start_idx = (page - 1) * int(data.get("page_size") or 10) + 1
        for idx, item in enumerate(items, start_idx):
            if isinstance(item, dict):
                lines.append(_format_candidate_line(idx, item, show_status=show_status))
        return with_feedback(execution, "\n".join(lines))

    return _render


def _resolve_parent_entry(cache: Any, result_id: str | None) -> EmployeeSearchResultSet | None:
    if result_id is None:
        return None
    cleaned = result_id.strip()
    if not cleaned:
        raise InvalidInputError(
            "invalid_result_id",
            "result_id 不能为空白字符串，新查请省略或传 null。",
        )
    entry = cache.get(cleaned)
    if entry is None or entry.closed:
        raise InvalidInputError(
            "employee_search_result_expired",
            "指定的 result_id 不存在、已淘汰失效或不属于当前会话，请省略 result_id 重新检索。",
        )
    return entry


def _build_pair(
    *,
    view_mode: EmployeeSearchViewMode,
    pool: CachePool[EmployeeSearchResultSet],
    search_tool_name: str,
    view_tool_name: str,
    search_args_model: type[BaseModel],
    view_args_model: type[BaseModel],
    search_title: str,
    view_title: str,
    runner: EmployeeFinderRunner,
    owner_employee_id: str | None = None,
    default_anchor_employee_id: str | None = None,
    cutoff_at: datetime | None = None,
    on_heartbeat: HeartbeatFn | None = None,
    search_progress: ToolProgress = DEFAULT_TOOL_PROGRESS,
    view_progress: ToolProgress = DEFAULT_TOOL_PROGRESS,
) -> tuple[RegisteredTool, RegisteredTool]:
    show_status = view_mode == "backstage_company"
    exclude_emp_id = owner_employee_id if view_mode == "foreground_colleague" else None
    backend: EmployeeSearchBackend = runner.backend
    inline_threshold = runner.settings.inline_preview_threshold

    async def exec_search(arguments: BaseModel) -> ToolExecution:
        try:
            cache = current_tool_cache(pool)
            desc = str(getattr(arguments, "description")).strip()
            if not desc:
                raise InvalidInputError(
                    "invalid_description",
                    "检索线索 description 不能为空白字符串。",
                )
            raw_rid = getattr(arguments, "result_id", None)
            requested_include_inactive = (
                bool(getattr(arguments, "include_inactive", False))
                if view_mode == "backstage_company"
                else False
            )

            parent = _resolve_parent_entry(cache, raw_rid)
            if parent is not None:
                effective_include_inactive = (
                    bool(requested_include_inactive and parent.include_inactive)
                    if view_mode == "backstage_company"
                    else False
                )
                re_read = await backend.list_by_ids(
                    parent.employee_ids,
                    include_inactive=effective_include_inactive,
                    exclude_employee_id=exclude_emp_id,
                )
                rec_map = {r.employee_id: r for r in re_read}
                allowed_ids = tuple(eid for eid in parent.employee_ids if eid in rec_map)
                assert set(allowed_ids) <= set(parent.employee_ids)
                if not allowed_ids:
                    return ToolExecution(
                        result=ToolExecutionResult(
                            status="succeeded",
                            tool_result={
                                "count": 0,
                                "result_id": None,
                                "is_ambiguous": False,
                                "candidates": [],
                                "inline_threshold": inline_threshold,
                                "explanation": "父结果集内当前已无符合条件的员工，如需重查请省略 result_id。",
                            },
                        )
                    )
            else:
                effective_include_inactive = requested_include_inactive if view_mode == "backstage_company" else False
                re_read = await backend.list_employees(
                    include_inactive=effective_include_inactive,
                    exclude_employee_id=exclude_emp_id,
                )
                allowed_ids = tuple(r.employee_id for r in re_read)
                if not allowed_ids:
                    return ToolExecution(
                        result=ToolExecutionResult(
                            status="succeeded",
                            tool_result={
                                "count": 0,
                                "result_id": None,
                                "is_ambiguous": False,
                                "candidates": [],
                                "inline_threshold": inline_threshold,
                                "explanation": "当前范围内暂无可选员工。",
                            },
                        )
                    )

            outcome = await runner.run(
                query_description=desc,
                view_mode=view_mode,
                initial_allowed_ids=allowed_ids,
                include_inactive=effective_include_inactive,
                exclude_employee_id=exclude_emp_id,
                owner_employee_id=owner_employee_id,
                default_anchor_employee_id=default_anchor_employee_id,
                cutoff_at=cutoff_at,
                on_heartbeat=on_heartbeat,
            )
            if not outcome.submitted:
                incomplete_next_step = "请补充更清晰的姓名、部门或岗位线索后重试。"
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="failed",
                        failure_mode="correctable",
                        tool_result={
                            "code": "employee_search_incomplete",
                            "reason": "本轮检索未能完成有效提交，未生成候选结果。",
                            "next_step": incomplete_next_step,
                        },
                        system_guidence=[
                            build_tool_guidance(
                                kind="action_guidance",
                                reason="本轮员工检索未完成有效提交，未生成可用 result_id。",
                                required_action="请补充更具体的姓名、别名、部门或岗位线索后重新调用本工具，严禁编造员工 ID。",
                            )
                        ],
                    )
                )

            allowed_set = set(allowed_ids)
            final_records = (
                await backend.list_by_ids(
                    outcome.employee_ids,
                    include_inactive=effective_include_inactive,
                    exclude_employee_id=exclude_emp_id,
                )
                if outcome.employee_ids
                else []
            )
            final_map = {r.employee_id: r for r in final_records}
            final_ids = tuple(eid for eid in outcome.employee_ids if eid in final_map and eid in allowed_set)
            assert set(final_ids) <= allowed_set
            final_reasons = {
                eid: outcome.match_reasons.get(eid, "")
                for eid in final_ids
                if outcome.match_reasons.get(eid)
            }

            if not final_ids:
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "count": 0,
                            "result_id": None,
                            "is_ambiguous": False,
                            "candidates": [],
                            "inline_threshold": inline_threshold,
                            "explanation": outcome.explanation,
                        },
                    )
                )

            rid = f"emp-query:{new_uuid_v4()}"
            entry = EmployeeSearchResultSet(
                result_id=rid,
                employee_ids=final_ids,
                match_reasons=final_reasons,
                explanation=outcome.explanation,
                include_inactive=effective_include_inactive,
                view_mode=view_mode,
            )
            cache.put(rid, entry)

            inline_candidates = (
                [
                    _format_candidate_dict(
                        final_map[eid],
                        final_reasons.get(eid, ""),
                        show_status=show_status,
                    )
                    for eid in final_ids
                ]
                if len(final_ids) <= inline_threshold
                else []
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "result_id": rid,
                        "count": len(final_ids),
                        "is_ambiguous": len(final_ids) > 1,
                        "candidates": inline_candidates,
                        "inline_threshold": inline_threshold,
                        "has_more_pages": len(final_ids) > inline_threshold,
                        "explanation": outcome.explanation,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_view(arguments: BaseModel) -> ToolExecution:
        try:
            cache = current_tool_cache(pool)
            rid = str(getattr(arguments, "result_id")).strip()
            page = int(getattr(arguments, "page", 1))
            page_size = int(getattr(arguments, "page_size", 10))
            entry = _resolve_parent_entry(cache, rid)
            assert entry is not None

            live_records = await backend.list_by_ids(
                entry.employee_ids,
                include_inactive=entry.include_inactive,
                exclude_employee_id=exclude_emp_id,
            )
            live_map = {r.employee_id: r for r in live_records}
            ordered_live = [live_map[eid] for eid in entry.employee_ids if eid in live_map]
            total = len(ordered_live)
            if total == 0:
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "result_id": rid,
                            "page": 1,
                            "page_size": page_size,
                            "total_count": 0,
                            "total_pages": 0,
                            "items": [],
                        },
                    )
                )
            total_pages = math.ceil(total / page_size)
            if page > total_pages:
                raise InvalidInputError(
                    "page_out_of_range",
                    f"页码超出范围：当前有效共 {total} 人，共 {total_pages} 页（请传 1~{total_pages}）。",
                )
            start = (page - 1) * page_size
            page_slice = ordered_live[start : start + page_size]
            items = [
                _format_candidate_dict(
                    rec,
                    entry.match_reasons.get(rec.employee_id, ""),
                    show_status=show_status,
                )
                for rec in page_slice
            ]
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "result_id": rid,
                        "page": page,
                        "page_size": page_size,
                        "total_count": total,
                        "total_pages": total_pages,
                        "items": items,
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    ambiguity_hint = (
        "存在多个候选结果，请先向主人确认具体接收人后再发起协同。"
        if view_mode == "foreground_colleague"
        else None
    )
    search_tool = RegisteredTool(
        name=search_tool_name,
        description=tool_description_from_model(search_args_model),
        arguments_model=search_args_model,
        handler=keep_workspace,
        executor=exec_search,
        return_types=("ordinary",),
        progress=search_progress,
        hooks=(
            FeedbackOnlyHook(
                _render_outer_search_feedback(
                    title=search_title,
                    view_tool_name=view_tool_name,
                    search_tool_name=search_tool_name,
                    show_status=show_status,
                    ambiguity_hint=ambiguity_hint,
                )
            ),
        ),
        read_pools=(pool,),
        write_pools=(pool,),
    )
    view_tool = RegisteredTool(
        name=view_tool_name,
        description=tool_description_from_model(view_args_model),
        arguments_model=view_args_model,
        handler=keep_workspace,
        executor=exec_view,
        return_types=("ordinary",),
        progress=view_progress,
        hooks=(FeedbackOnlyHook(_render_outer_view_feedback(title=view_title, show_status=show_status)),),
        read_pools=(pool,),
    )
    return search_tool, view_tool


def build_foreground_colleague_search_tools(
    *,
    owner_employee_id: str,
    runner: EmployeeFinderRunner,
) -> tuple[RegisteredTool, RegisteredTool]:
    """构建前台个人 Wisp 使用的 find_colleague_wisp 与 view_colleague_candidates（绑定单例前台缓存池）。"""
    return _build_pair(
        view_mode="foreground_colleague",
        pool=FOREGROUND_EMPLOYEE_CACHE_POOL,
        search_tool_name="find_colleague_wisp",
        view_tool_name="view_colleague_candidates",
        search_args_model=FindColleagueWispArguments,
        view_args_model=ViewColleagueCandidatesArguments,
        search_title="查找同事 Wisp",
        view_title="同事候选分页列表",
        runner=runner,
        owner_employee_id=owner_employee_id,
        search_progress=ToolProgress(type="a2a", message="正在感知团队脉络"),
        view_progress=ToolProgress(type="a2a", message="正在聚焦相关节点"),
    )


def build_backstage_employee_search_tools(
    *,
    runner: EmployeeFinderRunner,
    default_anchor_employee_id: str | None = None,
    cutoff_at: datetime | None = None,
    on_heartbeat: HeartbeatFn | None = None,
) -> tuple[RegisteredTool, RegisteredTool]:
    """构建后台 Stage 2 使用的 search_employees 与 view_employee_candidates（绑定单例后台缓存池）。"""
    return _build_pair(
        view_mode="backstage_company",
        pool=BACKSTAGE_EMPLOYEE_CACHE_POOL,
        search_tool_name="search_employees",
        view_tool_name="view_employee_candidates",
        search_args_model=SearchEmployeesArguments,
        view_args_model=ViewEmployeeCandidatesArguments,
        search_title="检索系统员工",
        view_title="员工候选分页列表",
        runner=runner,
        default_anchor_employee_id=default_anchor_employee_id,
        cutoff_at=cutoff_at,
        on_heartbeat=on_heartbeat,
    )
