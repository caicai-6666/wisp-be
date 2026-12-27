"""工具层共享辅助：工作区透传、反馈专用替换、错误映射、围栏转义与 Schema 递归审计。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any

from agent_core import RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.tool.result import OrdinaryToolContent
from agent_core.core.tool.runtime_context import current_tool_runtime

from app.service.errors import (
    AuthenticationError,
    AuthorizationError,
    BusinessConflictError,
    BusinessPolicyError,
    InvalidInputError,
    ResourceNotFoundError,
    ServiceError,
    ServiceUnavailableError,
)

FORBIDDEN_MODEL_SCHEMA_FIELDS = frozenset({"owner_employee_id", "wisp_tree_id", "auth_subject"})


@dataclass(frozen=True)
class SchemaEnrichedRegisteredTool(RegisteredTool):
    """宿主侧公开扩展：在不修改上游源码前提下补全工具 Schema 数组 items 描述。"""

    item_descriptions: tuple[tuple[str, str], ...] = ()

    def definition(self) -> dict[str, Any]:
        defn = deepcopy(super().definition())
        fn = defn.get("function") or {}
        params = fn.get("parameters") or {}
        mapping = dict(self.item_descriptions)
        _fill_item_descriptions(params, mapping, path="")
        return defn


def _fill_item_descriptions(node: Any, mapping: dict[str, str], *, path: str) -> None:
    if not isinstance(node, dict):
        return
    defs = node.get("$defs")
    if isinstance(defs, dict):
        for def_name, def_schema in defs.items():
            _fill_item_descriptions(def_schema, mapping, path=f"$defs.{def_name}")
    props = node.get("properties")
    if isinstance(props, dict):
        for field_name, field_schema in props.items():
            full_path = f"{path}.{field_name}" if path else field_name
            _fill_item_descriptions(field_schema, mapping, path=full_path)
    items = node.get("items")
    if isinstance(items, dict):
        if not str(items.get("description") or "").strip():
            # 按完整路径、末段字段名依次匹配，避免漏填。
            desc = mapping.get(path) or mapping.get(path.rsplit(".", 1)[-1]) or "列表元素值。"
            items["description"] = desc
        _fill_item_descriptions(items, mapping, path=f"{path}[]")
    for comb in ("anyOf", "oneOf", "allOf"):
        branches = node.get(comb)
        if isinstance(branches, list):
            for idx, branch in enumerate(branches):
                _fill_item_descriptions(branch, mapping, path=f"{path}.{comb}[{idx}]")


def enrich_registered_tool(
    tool: RegisteredTool,
    item_descriptions: Mapping[str, str] | None = None,
) -> SchemaEnrichedRegisteredTool:
    """将任意 RegisteredTool 包装为宿主侧补全了数组 items 描述的等价注册项。"""
    existing = dict(tool.item_descriptions) if isinstance(tool, SchemaEnrichedRegisteredTool) else {}
    if item_descriptions:
        existing.update(item_descriptions)
    return SchemaEnrichedRegisteredTool(
        name=tool.name,
        description=tool.description,
        arguments_model=tool.arguments_model,
        handler=tool.handler,
        parser=tool.parser,
        executor=tool.executor,
        return_types=tool.return_types,
        page_resolver=tool.page_resolver,
        progress=tool.progress,
        progress_factory=tool.progress_factory,
        output_kind=tool.output_kind,
        deliver_output=tool.deliver_output,
        hooks=tool.hooks,
        persist_result=tool.persist_result,
        retry_guidance=tool.retry_guidance,
        read_pools=tool.read_pools,
        write_pools=tool.write_pools,
        item_descriptions=tuple(sorted(existing.items())),
    )


def keep_workspace(_name: str, _raw: str, workspace: Any, _arguments: Any) -> Any:
    """业务工具不改写 agent-core 短期工作区快照，直接透传原工作区。"""
    return workspace


def with_feedback(execution: ToolExecution, text: str) -> ToolExecution:
    """仅替换模型可读正文（OrdinaryToolContent），严禁改写结构化结果与状态。"""
    content = OrdinaryToolContent(text=text)
    return replace(execution, result=execution.result.model_copy(update={"content": content}))


def current_source_task_id() -> str | None:
    """在工具 execute 期间读取当前任务 ID 用于来源溯源；脱离执行上下文返回 None。"""
    try:
        runtime_ctx = current_tool_runtime()
        journal = getattr(runtime_ctx, "journal", None)
        task = getattr(journal, "task", None)
        task_id = getattr(task, "id", None)
        return str(task_id) if task_id else None
    except Exception:
        return None


def error_execution(exc: Exception) -> ToolExecution:
    """将业务异常分类为 correctable / failed / dependency 结构化失败回执。"""
    if isinstance(exc, (AuthenticationError, AuthorizationError, ServiceUnavailableError)):
        mode = "dependency"
        next_step = "当前身份或宿主依赖不可用，请停止自动重试并提示主人检查登录状态或稍后再试。"
    elif isinstance(exc, (InvalidInputError, ResourceNotFoundError, BusinessPolicyError, ValueError)):
        mode = "correctable"
        next_step = "请按错误原因修正参数、核对本人记录标识或向主人确认后再试。"
    elif isinstance(exc, BusinessConflictError):
        mode = "failed"
        next_step = "请先刷新/查询最新记录状态或更换幂等键，勿盲目重放写操作。"
    elif isinstance(exc, ServiceError):
        mode = "failed"
        next_step = "操作未能确认完成，请先核对权威台账状态后再决定下一步。"
    else:
        mode = "failed"
        return ToolExecution(
            result=ToolExecutionResult(
                status="failed",
                failure_mode=mode,
                tool_result={
                    "code": "unexpected_tool_error",
                    "reason": "工具执行失败，未产生已确认的变更。",
                    "next_step": "请先通过查询工具核对当前状态，或告知主人稍后重试。",
                },
            )
        )

    code = exc.code if isinstance(exc, ServiceError) else "invalid_request"
    reason = exc.message if isinstance(exc, ServiceError) else str(exc)
    return ToolExecution(
        result=ToolExecutionResult(
            status="failed",
            failure_mode=mode,
            tool_result={
                "code": code,
                "reason": reason,
                "next_step": next_step,
            },
        )
    )


def render_error_feedback(title: str, execution: ToolExecution) -> ToolExecution:
    """统一渲染不含 JSON 外壳与内部堆栈的中文失败提示。"""
    payload = execution.result.tool_result
    reason = str(payload.get("reason") or "操作未完成") if isinstance(payload, dict) else "操作未完成"
    next_step = (
        str(payload.get("next_step") or "请核对参数后重试。")
        if isinstance(payload, dict)
        else "请核对参数后重试。"
    )
    text = f"### {title}未完成\n- 原因：{reason}\n- 下一步：{next_step}"
    return with_feedback(execution, text)


def sanitize_inline(value: str, *, max_len: int = 200) -> str:
    """转义行内控制字符与换行，防止外部资料伪造结构化字段。"""
    cleaned = value.replace("\r", " ").replace("\n", " ").replace("`", "'").strip()
    return cleaned[:max_len]


def fence_untrusted_text(text: str) -> str:
    """将用户正文或附件摘录放入安全围栏块，避免误读为控制指令。"""
    safe = text.replace("```", "'''")
    return f"```text\n{safe}\n```"


def validate_tool_definitions(definitions: Sequence[dict[str, Any]]) -> None:
    """递归核验实际发送给模型的原始 tools 定义：零重名、properties 与数组 items 全有非空 description、禁泄露身份隔离键。"""
    seen_names: set[str] = set()
    for definition in definitions:
        fn = definition.get("function") or {}
        tool_name = str(fn.get("name") or "")
        if not tool_name:
            raise ValueError("存在缺少 name 的工具定义")
        if tool_name in seen_names:
            raise ValueError(f"检测到重复工具名：{tool_name}")
        seen_names.add(tool_name)
        if not str(fn.get("description") or "").strip():
            raise ValueError(f"工具 {tool_name} 缺少非空 description")
        params = fn.get("parameters") or {}
        defs = params.get("$defs") or {}
        _walk_schema(tool_name, params, defs, path="")


def validate_tool_schemas(tools: Sequence[RegisteredTool]) -> None:
    """递归核验 RegisteredTool 集合生成的数据定义。"""
    validate_tool_definitions([tool.definition() for tool in tools])


def _walk_schema(tool_name: str, node: Any, defs: dict[str, Any], *, path: str) -> None:
    if not isinstance(node, dict):
        return
    if "$ref" in node:
        ref = str(node["$ref"]).rsplit("/", 1)[-1]
        if ref in defs:
            _walk_schema(tool_name, defs[ref], defs, path=path)
    props = node.get("properties")
    if isinstance(props, dict):
        for field_name, field_schema in props.items():
            full_path = f"{path}.{field_name}" if path else field_name
            if field_name in FORBIDDEN_MODEL_SCHEMA_FIELDS:
                raise ValueError(f"工具 {tool_name} 严禁向模型暴露字段：{full_path}")
            if not isinstance(field_schema, dict) or not str(field_schema.get("description") or "").strip():
                raise ValueError(f"工具 {tool_name} 字段 {full_path} 缺少非空 description")
            _walk_schema(tool_name, field_schema, defs, path=full_path)
    items = node.get("items")
    if isinstance(items, dict):
        if not str(items.get("description") or "").strip():
            raise ValueError(f"工具 {tool_name} 数组元素 {path}[] 缺少非空 description")
        _walk_schema(tool_name, items, defs, path=f"{path}[]")
    for comb in ("anyOf", "oneOf", "allOf"):
        branches = node.get(comb)
        if isinstance(branches, list):
            for idx, branch in enumerate(branches):
                _walk_schema(tool_name, branch, defs, path=f"{path}.{comb}[{idx}]")
