"""工具层共享辅助：工作区透传、反馈专用替换、错误映射、围栏转义与 Schema 递归审计。"""

from __future__ import annotations

import inspect
import re
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any, Literal

from agent_core import RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.prompt.guidance import SystemGuidenceKind, build_system_guidence_message
from agent_core.core.tool.result import OrdinaryToolContent, ToolGuidance
from agent_core.core.tool.runtime_context import current_tool_runtime
from pydantic import BaseModel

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
_REDACTED_ID_PLACEHOLDER = "[已脱敏编号]"
_STD_UUID_PATTERN = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_COMPACT_UUID_PATTERN = re.compile(r"[0-9a-fA-F]{32,}")


def redact_internal_ids(
    raw: str,
    *,
    secret_ids: Sequence[str | None] = (),
    preserve_newlines: bool = False,
) -> str:
    """遮盖已知内部标识及任意标准/紧凑 UUID（含紧邻十六进制字符）。"""
    if preserve_newlines:
        text = raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    else:
        text = raw.replace("\r", " ").replace("\n", " ").strip()
    if not text:
        return ""
    candidates: set[str] = set()
    for sid in secret_ids:
        if not sid or not sid.strip():
            continue
        cleaned = sid.strip()
        candidates.add(cleaned)
        if len(cleaned) == 36 and "-" in cleaned:
            candidates.add(cleaned.replace("-", ""))
    for candidate in sorted(candidates, key=len, reverse=True):
        text = re.sub(re.escape(candidate), _REDACTED_ID_PLACEHOLDER, text, flags=re.IGNORECASE)
    text = _STD_UUID_PATTERN.sub(_REDACTED_ID_PLACEHOLDER, text)
    text = _COMPACT_UUID_PATTERN.sub(_REDACTED_ID_PLACEHOLDER, text)
    return text


def tool_description_from_model(model: type[BaseModel]) -> str:
    """从 Pydantic 参数类 docstring 提取标准化工具总描述（单一描述源）。"""
    text = inspect.cleandoc(model.__doc__ or "")
    if not text.strip():
        raise ValueError(f"工具参数模型 {model.__name__} 缺少非空类 docstring")
    return text


def _strip_schema_titles(node: Any, *, in_properties: bool = False) -> None:
    """递归移除 Pydantic 自动生成的 Schema title 元数据；保留 properties 中名为 title 的真实业务字段。"""
    if isinstance(node, dict):
        if not in_properties:
            node.pop("title", None)
        for key, value in list(node.items()):
            _strip_schema_titles(value, in_properties=(key == "properties"))
    elif isinstance(node, list):
        for item in node:
            _strip_schema_titles(item, in_properties=False)


def compact_tool_json_schema(schema: dict[str, Any]) -> None:
    """消除重复复制到 parameters.description 的总描述及自动生成的 Schema title 元数据。"""
    schema.pop("description", None)
    _strip_schema_titles(schema, in_properties=False)


def compact_nested_json_schema(schema: dict[str, Any]) -> None:
    """嵌套子模型保留自身 description，仅移除自动生成的 Schema title 元数据。"""
    _strip_schema_titles(schema, in_properties=False)


@dataclass(frozen=True)
class SchemaEnrichedRegisteredTool(RegisteredTool):
    """宿主侧公开扩展：在不修改上游源码前提下补全工具 Schema 数组 items 描述并消除重复元数据。"""

    item_descriptions: tuple[tuple[str, str], ...] = ()

    def definition(self) -> dict[str, Any]:
        defn = deepcopy(super().definition())
        fn = defn.get("function") or {}
        params = fn.get("parameters") or {}
        mapping = dict(self.item_descriptions)
        _fill_item_descriptions(params, mapping, path="")
        compact_tool_json_schema(params)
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


def build_tool_guidance(
    *,
    kind: SystemGuidenceKind,
    reason: str,
    required_action: str,
    source: Literal["tool", "workspace"] = "tool",
) -> ToolGuidance:
    """构造标准 <system-guidence> ToolGuidance，统一委托 agent-core 原生构造器并脱敏 UUID。"""
    safe_reason = redact_internal_ids(reason, preserve_newlines=True) or "操作未完成。"
    safe_action = redact_internal_ids(required_action, preserve_newlines=True) or "请核对当前状态与参数后再试。"
    return ToolGuidance(
        source=source,
        message=build_system_guidence_message(
            kind=kind,
            reason=safe_reason,
            required_action=safe_action,
        ),
    )


def with_system_guidance(
    execution: ToolExecution,
    *guidances: ToolGuidance,
) -> ToolExecution:
    """仅向 execution.result.system_guidence 追加提示，严禁改写 tool_result 或 content。"""
    if not guidances:
        return execution
    merged = [*execution.result.system_guidence, *guidances]
    return replace(execution, result=execution.result.model_copy(update={"system_guidence": merged}))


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


def error_execution(
    exc: Exception,
    *,
    required_action: str | None = None,
    guidance_kind: SystemGuidenceKind | None = None,
) -> ToolExecution:
    """将业务异常分类为 correctable / failed / dependency 并按需附带原生 ToolGuidance。"""
    if isinstance(exc, (AuthenticationError, AuthorizationError, ServiceUnavailableError)):
        mode = "dependency"
        next_step = "当前身份或宿主依赖不可用，请停止自动重试并提示主人检查登录状态或稍后再试。"
        default_kind: SystemGuidenceKind | None = None
        fallback_reason = "当前身份或宿主依赖不可用。"
    elif isinstance(exc, (InvalidInputError, ResourceNotFoundError, BusinessPolicyError, ValueError)):
        mode = "correctable"
        next_step = (
            required_action.strip()
            if required_action and required_action.strip()
            else "请按错误原因修正参数、核对本人记录标识或向主人确认后再试。"
        )
        default_kind = guidance_kind or "invalid_action"
        fallback_reason = "请求参数或当前操作不满足业务约束。"
    elif isinstance(exc, BusinessConflictError):
        mode = "failed"
        next_step = (
            required_action.strip()
            if required_action and required_action.strip()
            else "请先刷新/查询最新记录状态或更换幂等键，勿盲目重放写操作。"
        )
        default_kind = guidance_kind or "action_guidance"
        fallback_reason = "记录状态已发生并发变更或存在冲突。"
    elif isinstance(exc, ServiceError):
        mode = "failed"
        next_step = (
            required_action.strip()
            if required_action and required_action.strip()
            else "操作未能确认完成，请先核对权威台账状态后再决定下一步。"
        )
        default_kind = guidance_kind if required_action and required_action.strip() else None
        fallback_reason = "操作未能确认完成。"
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
    raw_reason = (exc.message if isinstance(exc, ServiceError) else str(exc)).strip()
    reason = raw_reason or fallback_reason
    guidances: list[ToolGuidance] = []
    if mode != "dependency" and default_kind is not None:
        guidances.append(
            build_tool_guidance(
                kind=default_kind,
                reason=reason,
                required_action=next_step,
            )
        )
    return ToolExecution(
        result=ToolExecutionResult(
            status="failed",
            failure_mode=mode,
            tool_result={
                "code": code,
                "reason": reason,
                "next_step": next_step,
            },
            system_guidence=guidances,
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


PUBLIC_FILTER_SCHEMA_ALLOWLIST: dict[str, frozenset[str]] = {
    "list_public_artifacts": frozenset({"owner_employee_id"}),
}


def _walk_schema(tool_name: str, node: Any, defs: dict[str, Any], *, path: str) -> None:
    if not isinstance(node, dict):
        return
    if path == "" and isinstance(defs, dict):
        for def_name, def_schema in defs.items():
            _walk_schema(tool_name, def_schema, defs, path=f"$defs.{def_name}")
    if "$ref" in node:
        ref = str(node["$ref"]).rsplit("/", 1)[-1]
        if ref in defs:
            _walk_schema(tool_name, defs[ref], defs, path=path)
    props = node.get("properties")
    if isinstance(props, dict):
        allowed = PUBLIC_FILTER_SCHEMA_ALLOWLIST.get(tool_name, frozenset())
        for field_name, field_schema in props.items():
            full_path = f"{path}.{field_name}" if path else field_name
            if field_name in FORBIDDEN_MODEL_SCHEMA_FIELDS and field_name not in allowed:
                raise ValueError(f"工具 {tool_name} 严禁向模型暴露字段：{full_path}")
            if not isinstance(field_schema, dict) or not str(field_schema.get("description") or "").strip():
                raise ValueError(f"工具 {tool_name} 字段 {full_path} 缺少非空 description")
            _walk_schema(tool_name, field_schema, defs, path=full_path)
    extra = node.get("additionalProperties")
    if isinstance(extra, dict) and extra:
        if not str(extra.get("description") or "").strip():
            raise ValueError(f"工具 {tool_name} 动态属性 {path or 'root'}.additionalProperties 缺少非空 description")
        _walk_schema(tool_name, extra, defs, path=f"{path}.additionalProperties" if path else "additionalProperties")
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
