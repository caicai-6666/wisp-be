"""内层员工检索子 Agent 全部 8 个可组合原子工具（支持 extra_scope_tools 预留图谱扩展）。"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Annotated, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.json_codec import load_model_json, validate_model_payload
from pydantic import BaseModel, ConfigDict, Field

from app.model import EmployeeRecord
from app.tool.common import (
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

from .models import EmployeeFinderSubmission, EmployeeSearchBackend, EmployeeSearchViewMode
from .pool import EmployeeCandidatePool


class ListDepartmentsArguments(BaseModel):
    """当你需要了解当前候选范围内有哪些部门及人数分布时，使用这个工具。返回部门名称与人数；随后传关键词给 search_by_department 或调其他检索工具收窄。省略 scope_id 查看初始范围，空结果说明当前无可选部门。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选候选工作集编号，取自上一步检索工具；省略或 null 统计初始范围。",
    )


class SearchByDepartmentArguments(BaseModel):
    """当你需要按部门名称筛选候选员工时，使用这个工具。返回新 scope_id、命中人数与简短预览；随后可继续传 scope_id 精筛、调 combine_candidate_scopes 合并或调 submit_employee_search 提交。零命中时可放宽 exact=false 或换词。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    keyword: str = Field(
        min_length=1,
        max_length=100,
        description="部门关键词，如\"财务\"。",
    )
    exact: bool = Field(
        default=False,
        description="true 精确匹配/false 模糊匹配（默认）。",
    )
    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选候选工作集编号，取自上一步工具；省略或 null 查初始范围。",
    )


class SearchByNameArguments(BaseModel):
    """当你需要按正式姓名筛选候选员工时，使用这个工具。返回新 scope_id、命中人数与简短预览；随后可继续收窄、合并或调 submit_employee_search 提交。若仅知称呼或昵称，改调 search_by_alias，零命中如实汇报勿编造 ID。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    keyword: str = Field(
        min_length=1,
        max_length=100,
        description="员工正式姓名关键词，如\"周明远\"。",
    )
    exact: bool = Field(
        default=False,
        description="true 精确匹配/false 模糊匹配（默认）。",
    )
    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选候选工作集编号，取自上一步工具；省略或 null 查初始范围。",
    )


class SearchByAliasArguments(BaseModel):
    """当你需要按昵称、简称或英文别名筛选候选员工时，使用这个工具。返回新 scope_id、命中人数与简短预览；随后可继续收窄、合并或调 submit_employee_search 提交。零命中可尝试 search_by_name 或 search_by_title。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    keyword: str = Field(
        min_length=1,
        max_length=100,
        description="别名、昵称或英文简称，如\"老周\"。",
    )
    exact: bool = Field(
        default=False,
        description="true 精确匹配/false 模糊匹配（默认）。",
    )
    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选候选工作集编号，取自上一步工具；省略或 null 查初始范围。",
    )


class SearchByTitleArguments(BaseModel):
    """当你需要按岗位或职责头衔筛选候选员工时，使用这个工具。返回新 scope_id、命中人数与简短预览；随后可继续收窄、合并或调 submit_employee_search 提交。零命中可放宽 exact=false 或改按部门查找。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    keyword: str = Field(
        min_length=1,
        max_length=100,
        description="岗位或头衔关键词，如\"采购\"。",
    )
    exact: bool = Field(
        default=False,
        description="true 精确匹配/false 模糊匹配（默认）。",
    )
    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选候选工作集编号，取自上一步工具；省略或 null 查初始范围。",
    )


class ListRecentCollaboratorsArguments(BaseModel):
    """当你需要按近期协作记录缩小候选范围时，使用这个工具。返回按最近互动与频次排序的新 scope_id 及预览；随后可传给其他工具继续收窄或调 combine_candidate_scopes 取交集。无互动记录时返回空集合，勿据此编造关系。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    anchor_employee_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选锚点员工 ID；前台仅限当前主人（省略自动用本人），后台省略用默认锚点。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="最多返回的近期协作人数（1~100，默认 20）。",
    )
    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选候选工作集编号，取自上一步工具；省略或 null 查初始范围。",
    )


class CombineCandidateScopesArguments(BaseModel):
    """当你需要对两个及以上候选工作集取交集或并集时，使用这个工具。返回新 scope_id、命中人数与简短预览；随后可继续筛查或传给 submit_employee_search。仅接受当前检索内已返回的 scope_id，失效编号会报错需重查。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    scope_ids: list[Annotated[str, Field(description="已返回的候选工作集编号 scope_id。")]] = Field(
        min_length=2,
        max_length=10,
        description="待合并的 scope_id 列表（2~10 个，均须取自前序工具返回）。",
    )
    mode: Literal["intersect", "union"] = Field(
        description="intersect 取交集（同时满足）；union 取并集（任一满足）。",
    )


class SubmitEmployeeSearchArguments(BaseModel):
    """当你需要提交本轮员工检索的最终候选结果时，使用这个工具。校验编号均在当前允许范围内后记录暂存结论并返回人数；成功后直接调 finish_task 收口。零命中可省略 scope_id 并传空列表，重提非法参数会撤销先前暂存结果。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    scope_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选最终候选工作集编号，取自前序工具；省略或 null 表示不绑定集合（用于零命中空提交或显式指定 ID）。",
    )
    ordered_employee_ids: list[Annotated[str, Field(description="前序工具返回的真实员工 ID。")]] = Field(
        default_factory=list,
        max_length=200,
        description="可选按相关度排序的员工 ID（≤200 条）；省略或 [] 时采纳 scope_id 全部成员，无 scope_id 则为空结果。",
    )
    match_reasons: dict[str, Annotated[str, Field(description="对应员工的简短中文命中原因。")]] = Field(
        default_factory=dict,
        description="可选员工 ID 到命中原因映射；仅填最终候选集内出现的 ID，省略或 {} 沿用前序原因。",
    )
    explanation: str = Field(
        default="",
        max_length=300,
        description="可选简短中文筛选说明；省略或传空字符串 \"\" 表示无额外说明（不支持 null）。",
    )


def _format_preview_lines(records: Sequence[EmployeeRecord], reasons: dict[str, str], *, show_status: bool) -> list[str]:
    lines: list[str] = []
    for idx, rec in enumerate(records[:10], 1):
        status_part = f" | 状态：{rec.status}" if show_status else ""
        reason = reasons.get(rec.employee_id) or ""
        reason_part = f" | 原因：{sanitize_inline(reason, max_len=60)}" if reason else ""
        lines.append(
            f"{idx}. {sanitize_inline(rec.display_name)} | 部门：{sanitize_inline(rec.department or '未设')} "
            f"| 岗位：{sanitize_inline(rec.title or '未设')}{status_part}{reason_part} | ID：`{rec.employee_id}`"
        )
    if len(records) > 10:
        lines.append(f"（共 {len(records)} 人，已预览前 10 人；可继续叠加条件收窄。）")
    return lines


def _render_departments_feedback(
    _args: ListDepartmentsArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("统计部门分布", execution)
    items = execution.result.tool_result.get("departments") or []
    if not items:
        return with_feedback(execution, "### 部门分布\n- 当前范围内暂无部门记录。")
    lines = ["### 部门分布"]
    for item in items:
        dept = sanitize_inline(str(item.get("department") or "")) or "未设部门"
        lines.append(f"- {dept}：{item.get('count')} 人")
    return with_feedback(execution, "\n".join(lines))


def _render_scope_feedback(title: str):
    def _render(_args: BaseModel, execution: ToolExecution, _ctx: object) -> ToolExecution:
        if execution.result.status != "succeeded":
            return render_error_feedback(title, execution)
        data = execution.result.tool_result
        sid = data.get("scope_id")
        count = int(data.get("count") or 0)
        preview = data.get("preview_lines") or []
        header = f"### {title}（scope_id=`{sid}`，命中 {count} 人）"
        if count == 0:
            return with_feedback(execution, f"{header}\n- 未命中符合条件的员工。")
        return with_feedback(execution, "\n".join([header, *preview]))

    return _render


def _render_submit_feedback(
    _args: SubmitEmployeeSearchArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("提交员工检索结果", execution)
    count = int(execution.result.tool_result.get("count") or 0)
    return with_feedback(execution, f"已暂存检索结果（共 {count} 位候选员工）。请调用 finish_task 结束本轮检索。")


def build_employee_finder_sub_tools(
    *,
    backend: EmployeeSearchBackend,
    pool: EmployeeCandidatePool,
    submission: EmployeeFinderSubmission,
    view_mode: EmployeeSearchViewMode,
    include_inactive: bool,
    exclude_employee_id: str | None = None,
    owner_employee_id: str | None = None,
    default_anchor_employee_id: str | None = None,
    cutoff_at: datetime | None = None,
    extra_scope_tools: Sequence[RegisteredTool] = (),
) -> tuple[RegisteredTool, ...]:
    """构建内层 8 个原子检索工具（及可选未来图谱扩展工具 extra_scope_tools）。"""
    show_status = view_mode == "backstage_company"

    async def _build_scope_execution(
        records: Sequence[EmployeeRecord],
        *,
        reasons: dict[str, str],
        parent_scope_id: str | None,
    ) -> ToolExecution:
        ordered_ids = [r.employee_id for r in records]
        rec_map = {r.employee_id: r for r in records}
        sid, kept_ids = pool.narrow(ordered_ids, reasons=reasons, parent_scope_id=parent_scope_id)
        kept_records = [rec_map[eid] for eid in kept_ids if eid in rec_map]
        kept_reasons = pool._reason_map(sid)
        return ToolExecution(
            result=ToolExecutionResult(
                status="succeeded",
                tool_result={
                    "scope_id": sid,
                    "count": len(kept_ids),
                    "employee_ids": list(kept_ids),
                    "preview_lines": _format_preview_lines(kept_records, kept_reasons, show_status=show_status),
                },
            )
        )

    async def exec_list_departments(arguments: ListDepartmentsArguments) -> ToolExecution:
        try:
            allowed = pool.resolve_scope(arguments.scope_id)
            rows = await backend.list_departments(
                include_inactive=include_inactive,
                exclude_employee_id=exclude_employee_id,
                allowed_ids=allowed,
            )
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "departments": [
                            {"department": dept or "未设部门", "count": cnt}
                            for dept, cnt in rows
                        ]
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_by_department(arguments: SearchByDepartmentArguments) -> ToolExecution:
        try:
            allowed = pool.resolve_scope(arguments.scope_id)
            rows = await backend.search_by_department(
                arguments.keyword,
                exact=arguments.exact,
                include_inactive=include_inactive,
                exclude_employee_id=exclude_employee_id,
                allowed_ids=allowed,
            )
            reasons = {r.employee_id: f"部门匹配：{arguments.keyword.strip()}" for r in rows}
            return await _build_scope_execution(rows, reasons=reasons, parent_scope_id=arguments.scope_id)
        except Exception as exc:
            return error_execution(exc)

    async def exec_by_name(arguments: SearchByNameArguments) -> ToolExecution:
        try:
            allowed = pool.resolve_scope(arguments.scope_id)
            rows = await backend.search_by_name(
                arguments.keyword,
                exact=arguments.exact,
                include_inactive=include_inactive,
                exclude_employee_id=exclude_employee_id,
                allowed_ids=allowed,
            )
            reasons = {r.employee_id: f"姓名匹配：{arguments.keyword.strip()}" for r in rows}
            return await _build_scope_execution(rows, reasons=reasons, parent_scope_id=arguments.scope_id)
        except Exception as exc:
            return error_execution(exc)

    async def exec_by_alias(arguments: SearchByAliasArguments) -> ToolExecution:
        try:
            allowed = pool.resolve_scope(arguments.scope_id)
            rows = await backend.search_by_alias(
                arguments.keyword,
                exact=arguments.exact,
                include_inactive=include_inactive,
                exclude_employee_id=exclude_employee_id,
                allowed_ids=allowed,
            )
            reasons = {r.employee_id: f"别名匹配：{arguments.keyword.strip()}" for r in rows}
            return await _build_scope_execution(rows, reasons=reasons, parent_scope_id=arguments.scope_id)
        except Exception as exc:
            return error_execution(exc)

    async def exec_by_title(arguments: SearchByTitleArguments) -> ToolExecution:
        try:
            allowed = pool.resolve_scope(arguments.scope_id)
            rows = await backend.search_by_title(
                arguments.keyword,
                exact=arguments.exact,
                include_inactive=include_inactive,
                exclude_employee_id=exclude_employee_id,
                allowed_ids=allowed,
            )
            reasons = {r.employee_id: f"岗位匹配：{arguments.keyword.strip()}" for r in rows}
            return await _build_scope_execution(rows, reasons=reasons, parent_scope_id=arguments.scope_id)
        except Exception as exc:
            return error_execution(exc)

    async def exec_recent_collaborators(arguments: ListRecentCollaboratorsArguments) -> ToolExecution:
        try:
            if arguments.anchor_employee_id is not None and not arguments.anchor_employee_id.strip():
                raise ValueError("anchor_employee_id 不能为空白字符串。")
            requested_anchor = arguments.anchor_employee_id.strip() if arguments.anchor_employee_id is not None else None
            if view_mode == "foreground_colleague":
                if not owner_employee_id:
                    raise ValueError("前台协作检索缺少当前主人身份。")
                if requested_anchor is not None and requested_anchor != owner_employee_id:
                    raise ValueError("前台检索仅允许基于当前主人本人查看近期协作同事。")
                anchor = owner_employee_id
            else:
                anchor = requested_anchor or (default_anchor_employee_id.strip() if default_anchor_employee_id else None)
                if not anchor:
                    raise ValueError("当前未设置默认锚点，请显式指定 anchor_employee_id。")

            allowed = pool.resolve_scope(arguments.scope_id)
            collab_rows = await backend.list_recent_collaborator_ids(
                anchor,
                cutoff_at=cutoff_at,
                allowed_ids=allowed,
                limit=arguments.limit,
            )
            if not collab_rows:
                return await _build_scope_execution([], reasons={}, parent_scope_id=arguments.scope_id)

            ordered_collab_ids = [cid for cid, _cnt, _dt in collab_rows]
            live_records = await backend.list_by_ids(
                ordered_collab_ids,
                include_inactive=include_inactive,
                exclude_employee_id=exclude_employee_id,
            )
            rec_map = {r.employee_id: r for r in live_records}
            ordered_records = [rec_map[cid] for cid in ordered_collab_ids if cid in rec_map]
            reasons = {
                cid: f"近期协作（{cnt} 次）"
                for cid, cnt, _dt in collab_rows
                if cid in rec_map
            }
            return await _build_scope_execution(ordered_records, reasons=reasons, parent_scope_id=arguments.scope_id)
        except Exception as exc:
            return error_execution(exc)

    async def exec_combine(arguments: CombineCandidateScopesArguments) -> ToolExecution:
        try:
            sid, combined_ids = pool.combine(arguments.scope_ids, mode=arguments.mode)
            live_records = (
                await backend.list_by_ids(
                    combined_ids,
                    include_inactive=include_inactive,
                    exclude_employee_id=exclude_employee_id,
                )
                if combined_ids
                else []
            )
            rec_map = {r.employee_id: r for r in live_records}
            ordered_records = [rec_map[eid] for eid in combined_ids if eid in rec_map]
            reasons = pool._reason_map(sid)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "scope_id": sid,
                        "count": len(ordered_records),
                        "employee_ids": [r.employee_id for r in ordered_records],
                        "preview_lines": _format_preview_lines(ordered_records, reasons, show_status=show_status),
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    def _invalidate_submission() -> None:
        submission.employee_ids = ()
        submission.match_reasons = {}
        submission.explanation = ""
        submission.submitted = False

    def _parse_submit(raw: str) -> SubmitEmployeeSearchArguments:
        _invalidate_submission()
        return validate_model_payload(SubmitEmployeeSearchArguments, load_model_json(raw))

    async def exec_submit(arguments: SubmitEmployeeSearchArguments) -> ToolExecution:
        _invalidate_submission()
        try:
            final_ids, merged_reasons = pool.validate_final_submission(
                scope_id=arguments.scope_id,
                ordered_employee_ids=arguments.ordered_employee_ids,
                match_reasons=arguments.match_reasons,
            )
            submission.employee_ids = final_ids
            submission.match_reasons = merged_reasons
            submission.explanation = arguments.explanation.strip()[:300]
            submission.submitted = True
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={"count": len(final_ids), "employee_ids": list(final_ids)},
                )
            )
        except Exception as exc:
            _invalidate_submission()
            return error_execution(exc)

    core_tools = (
        RegisteredTool(
            name="list_departments",
            description=tool_description_from_model(ListDepartmentsArguments),
            arguments_model=ListDepartmentsArguments,
            handler=keep_workspace,
            executor=exec_list_departments,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_departments_feedback),),
        ),
        RegisteredTool(
            name="search_by_department",
            description=tool_description_from_model(SearchByDepartmentArguments),
            arguments_model=SearchByDepartmentArguments,
            handler=keep_workspace,
            executor=exec_by_department,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_scope_feedback("按部门检索结果")),),
        ),
        RegisteredTool(
            name="search_by_name",
            description=tool_description_from_model(SearchByNameArguments),
            arguments_model=SearchByNameArguments,
            handler=keep_workspace,
            executor=exec_by_name,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_scope_feedback("按姓名检索结果")),),
        ),
        RegisteredTool(
            name="search_by_alias",
            description=tool_description_from_model(SearchByAliasArguments),
            arguments_model=SearchByAliasArguments,
            handler=keep_workspace,
            executor=exec_by_alias,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_scope_feedback("按别名检索结果")),),
        ),
        RegisteredTool(
            name="search_by_title",
            description=tool_description_from_model(SearchByTitleArguments),
            arguments_model=SearchByTitleArguments,
            handler=keep_workspace,
            executor=exec_by_title,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_scope_feedback("按岗位检索结果")),),
        ),
        RegisteredTool(
            name="list_recent_collaborators",
            description=tool_description_from_model(ListRecentCollaboratorsArguments),
            arguments_model=ListRecentCollaboratorsArguments,
            handler=keep_workspace,
            executor=exec_recent_collaborators,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_scope_feedback("近期协作同事")),),
        ),
        RegisteredTool(
            name="combine_candidate_scopes",
            description=tool_description_from_model(CombineCandidateScopesArguments),
            arguments_model=CombineCandidateScopesArguments,
            handler=keep_workspace,
            executor=exec_combine,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_scope_feedback("组合候选集结果")),),
        ),
    )
    submit_tool = RegisteredTool(
        name="submit_employee_search",
        description=tool_description_from_model(SubmitEmployeeSearchArguments),
        arguments_model=SubmitEmployeeSearchArguments,
        handler=keep_workspace,
        parser=_parse_submit,
        executor=exec_submit,
        return_types=("ordinary",),
        hooks=(FeedbackOnlyHook(_render_submit_feedback),),
    )
    return (*core_tools, *extra_scope_tools, submit_tool)
