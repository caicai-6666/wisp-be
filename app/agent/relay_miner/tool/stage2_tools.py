"""结案核实与 Stage 2 现场还原工具组（多轮冻结分身池、异步保活心跳、片段防泄守卫与防截断幂等键）。"""

from __future__ import annotations

import asyncio
import hashlib
import re
import unicodedata
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Literal

from agent_core import FeedbackOnlyHook, RegisteredTool, ToolExecution, ToolExecutionResult
from agent_core.core.json_codec import load_model_json, validate_model_payload
from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.agent.employee_finder import (
    EmployeeFinderRunner,
    MySQLEmployeeSearchBackend,
    build_backstage_employee_search_tools,
)
from app.agent.wisp.runtime import FrozenAvatarSession, WispAgentManager
from app.model import Stage2BottleneckCategory, ensure_utc_datetime, ensure_uuid_v4, validate_stage2_findings
from app.model.text_guard import (
    SealedTextGuard,
    _SECRET_TOKEN_RE,
    _SHINGLE_LEN,
    _WHITESPACE_RE,
    is_high_entropy_token as _is_high_entropy_token,
    normalize_compact as _normalize_compact,
)
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.service.artifact import ArtifactService
from app.service.guidance_note import GuidanceNoteService
from app.tool.common import (
    compact_nested_json_schema,
    compact_tool_json_schema,
    error_execution,
    keep_workspace,
    render_error_feedback,
    sanitize_inline,
    tool_description_from_model,
    with_feedback,
)

StageHeartbeat = Callable[[str], None]
_SLOT_TAG_RE = re.compile(r"^[a-zA-Z0-9_-]{1,32}$")
_UNKNOWN_EMPLOYEE_ID_ERROR = "stage2_findings 包含未知员工 ID，仅允许填写系统内真实员工 ID。"


@asynccontextmanager
async def heartbeat_keepalive(
    on_heartbeat: StageHeartbeat | None,
    stage: str,
    *,
    interval_seconds: float = 15.0,
) -> AsyncIterator[None]:
    """在长耗时 LLM 或冻结分身等待期间周期性发出保活心跳。"""
    if on_heartbeat is None or interval_seconds <= 0:
        yield
        return
    stop_event = asyncio.Event()
    seq = 0

    async def _loop() -> None:
        nonlocal seq
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
                return
            except asyncio.TimeoutError:
                seq += 1
                with suppress(Exception):
                    on_heartbeat(f"{stage}:wait:{seq}")

    task = asyncio.create_task(_loop())
    try:
        yield
    finally:
        stop_event.set()
        task.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await task


def build_guidance_idempotency_key(
    run_id: str,
    event_id: str,
    employee_id: str,
    slot_tag: str,
) -> str:
    """生成不超过 128 字符且绝不截断 slot_tag 的完整语义防碰撞幂等键。"""
    plain = f"{run_id}:{event_id}:{employee_id}:{slot_tag}"
    if len(plain) <= 128:
        return plain
    digest = hashlib.sha256(f"{run_id}\x1f{event_id}\x1f{employee_id}\x1f{slot_tag}".encode("utf-8")).hexdigest()[:32]
    return f"rm:{digest}:{event_id}:{slot_tag}"


class FrozenAvatarPool:
    """按员工复用多轮冻结分身（矿工专用隔离：禁自主写小纸条、强制 cutoff_at、禁读隐藏或敏感原件正文）。"""

    def __init__(
        self,
        *,
        wisp_manager: WispAgentManager,
        employee_repo: EmployeeRepository,
        source_event_id: str | None = None,
        cutoff_at: datetime | None = None,
        sealed_guard: SealedTextGuard | None = None,
        on_heartbeat: StageHeartbeat | None = None,
        heartbeat_interval_seconds: float = 15.0,
    ) -> None:
        self._wisp_manager = wisp_manager
        self._employee_repo = employee_repo
        self._source_event_id = source_event_id
        self._cutoff_at = ensure_utc_datetime(cutoff_at) if cutoff_at is not None else None
        self._sealed_guard = sealed_guard
        self._on_heartbeat = on_heartbeat
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._sessions: dict[str, FrozenAvatarSession] = {}
        self.consulted_employee_ids: list[str] = []

    @property
    def employee_repo(self) -> EmployeeRepository:
        return self._employee_repo

    async def __aenter__(self) -> "FrozenAvatarPool":
        return self

    async def ask(self, employee_id: str, question: str) -> str:
        emp_id = employee_id.strip()
        if not emp_id:
            raise ValueError("employee_id 不能为空")
        session = self._sessions.get(emp_id)
        if session is None:
            emp = await self._employee_repo.get_by_id(emp_id)
            if emp is None or emp.status != "active":
                raise ValueError("目标员工不存在或未在职。")
            session = self._wisp_manager.open_frozen_avatar(
                emp,
                source_event_id=self._source_event_id,
                cutoff_at=self._cutoff_at,
                allow_write_guidance=False,
                allow_inspect_sensitive_artifacts=False,
                on_sensitive_chunk_read=(
                    self._sealed_guard.register_chunk if self._sealed_guard is not None else None
                ),
            )
            await session.__aenter__()
            self._sessions[emp_id] = session
        async with heartbeat_keepalive(
            self._on_heartbeat,
            f"avatar:{emp_id}",
            interval_seconds=self._heartbeat_interval_seconds,
        ):
            result = await session.ask(question)
        if emp_id not in self.consulted_employee_ids:
            self.consulted_employee_ids.append(emp_id)
        return str(result.answer or "")

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        for emp_id, session in list(self._sessions.items()):
            with suppress(Exception):
                await session.__aexit__(exc_type, exc, tb)
            self._sessions.pop(emp_id, None)


@dataclass
class ClosureVerdict:
    """结案核实裁定结果（硬校验真实根/叶成功问询证据与脱敏守卫）。"""

    decision: Literal["confirmed_done", "still_open", "awaiting_closure"] = "awaiting_closure"
    root_confirmed: bool = False
    leaf_all_clear: bool = False
    reason: str = ""
    safe_code: str = "no_verdict_submitted"
    guidance_ids_created: list[str] = field(default_factory=list)
    sealed_guard: SealedTextGuard = field(default_factory=SealedTextGuard)
    submitted: bool = False


@dataclass
class Stage2Submission:
    """Stage 2 现场还原提交结果（已过跨分段敏感片段拦截与 Stage2FindingsModel 校验）。"""

    summary: str = ""
    findings: dict[str, Any] = field(default_factory=dict)
    stage2_status: Literal["completed", "needs_followup"] = "completed"
    guidance_ids_created: list[str] = field(default_factory=list)
    sealed_guard: SealedTextGuard = field(default_factory=SealedTextGuard)
    submitted: bool = False


def collect_all_string_leaves(value: Any) -> list[str]:
    """递归提取任意对象中的全部非空字符串叶子（忽略字典键名以免 Schema 键误触发短原件）。"""
    leaves: list[str] = []

    def _walk(node: Any) -> None:
        if node is None:
            return
        if isinstance(node, str):
            if node:
                leaves.append(node)
            return
        if isinstance(node, BaseModel):
            _walk(node.model_dump(exclude_none=True))
            return
        if isinstance(node, Mapping):
            for v in node.values():
                _walk(v)
            return
        if isinstance(node, (list, tuple, set, frozenset)):
            for item in node:
                _walk(item)

    _walk(value)
    return leaves


async def validate_stage2_employee_ids(
    findings: Mapping[str, Any],
    employee_repo: EmployeeRepository,
) -> None:
    """核验 participants 与 bottlenecks 中全部非空员工 ID 均对应系统内真实员工记录（精确匹配）。"""
    candidate_ids: list[str] = []
    participants = findings.get("participants")
    if isinstance(participants, Sequence) and not isinstance(participants, (str, bytes)):
        for p in participants:
            if not isinstance(p, Mapping):
                raise ValueError(_UNKNOWN_EMPLOYEE_ID_ERROR)
            raw_eid = p.get("employee_id")
            if not isinstance(raw_eid, str) or not raw_eid.strip():
                raise ValueError(_UNKNOWN_EMPLOYEE_ID_ERROR)
            candidate_ids.append(raw_eid.strip())
    bottlenecks = findings.get("bottlenecks")
    if isinstance(bottlenecks, Sequence) and not isinstance(bottlenecks, (str, bytes)):
        for b in bottlenecks:
            if isinstance(b, Mapping):
                raw_eid = b.get("employee_id")
                if raw_eid is not None:
                    if not isinstance(raw_eid, str) or not raw_eid.strip():
                        raise ValueError(_UNKNOWN_EMPLOYEE_ID_ERROR)
                    candidate_ids.append(raw_eid.strip())
    seen: set[str] = set()
    for eid in candidate_ids:
        if eid in seen:
            continue
        seen.add(eid)
        emp = await employee_repo.get_by_id(eid)
        if emp is None or emp.employee_id != eid:
            raise ValueError(_UNKNOWN_EMPLOYEE_ID_ERROR)


class ConsultAvatarArguments(BaseModel):
    """当你需要向某位参与员工的只读分身提出核实问题或交叉追问时，使用这个工具。返回答复正文并自动复用同员工会话上下文；问询齐全后调本轮提交工具（submit_closure_verdict 或 submit_stage2_findings）。仅限真实在职员工，分身不读隐藏或敏感正文，失败勿编造表态。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="待问询员工 ID，取自事件根/叶或参与列表，须真实在职。",
    )
    question: str = Field(
        min_length=1,
        max_length=1000,
        description="具体核实问题，如\"下游是否已无未完阻塞？\"。",
    )


class ListArtifactsMetaArguments(BaseModel):
    """当你需要查看指定员工未删除的原件元数据、敏感级与可见性时，使用这个工具。返回编号、文件名、敏感级与可见性（不含正文）；需看正文时传 artifact_id 给 read_employee_artifact_chunk，否则继续核查或调本轮提交工具。不越冻结边界，空清单勿编造 ID。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="目标员工 ID，取自事件参与列表。",
    )
    include_withdrawn: bool = Field(
        default=False,
        description="预留兼容字段（已删除原件已物理清除，列表始终仅返回未删除原件）；省略或 false 即可。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=50,
        description="最大件数（1~50，默认 20）。",
    )


class ReadArtifactChunkArguments(BaseModel):
    """当你需要按字符偏移分段只读查看员工原件正文以核对依据时，使用这个工具。返回片段、总字数、next_offset 与脱敏警示；有后续时传 next_offset 续读，随后仅提取脱敏结论与指针并调本轮提交工具。隐藏或敏感原文严禁抄入任何提交或小纸条字段。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="原件归属员工 ID。",
    )
    artifact_id: str = Field(
        min_length=36,
        max_length=36,
        description="原件 36 位 UUID v4，取自 list_employee_artifacts_meta。",
    )
    offset: int = Field(
        default=0,
        ge=0,
        description="字符偏移，首次传 0，续读传上次返回的 next_offset。",
    )
    max_chars: int = Field(
        default=2000,
        ge=100,
        le=8000,
        description="单次最大字符数（100~8000，默认 2000）。",
    )


class ListGuidanceQueueArguments(BaseModel):
    """当你需要先检查某员工有效小纸条队列与余量以避免重复或超限时，使用这个工具。返回有效数、上限与主题内容；确有余量再调 leave_scoped_guidance_note，否则继续核查或调本轮提交工具。严格只读，勿将内部编号写入员工文案。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="目标员工 ID，取自事件参与列表。",
    )
    limit: int = Field(
        default=10,
        ge=1,
        le=50,
        description="最大展示条数（1~50，默认 10）。",
    )


class LeaveScopedGuidanceArguments(BaseModel):
    """当你需要给当前事件涉及的员工留一条绑定该事件的温和跟进小纸条时，使用这个工具。返回小纸条编号、员工与主题（演练模式返回 dry-run 占位标识且不实际写入）；写入前先调 list_employee_guidance_queue 核对余量，真实写入的小纸条会自动关联本轮任务，完成后继续核查或调本轮提交工具（切勿将演练占位标识填入 UUID 参数）。所有字段与 slot_tag 均禁含敏感原文或短码，满额或失败勿声称已写入。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="系统内真实目标员工 ID。",
    )
    slot_tag: str = Field(
        default="followup",
        min_length=1,
        max_length=32,
        description="同事件防重短标签（1~32 位 ASCII 字母/数字/_/-，如\"budget_check\"，默认 followup）；禁含敏感短码。",
    )
    topic: str = Field(
        min_length=1,
        max_length=128,
        description="简短主题，如\"审批节点确认\"；禁含内部编号或敏感原文。",
    )
    guidance_text: str = Field(
        min_length=1,
        max_length=1000,
        description="以贴身助手自发帮主人记清、防遗漏的温和备忘视角撰写；禁查岗/后台核实/事件闭环/他人反映等上帝视角、敏感原文、片段或短码。",
    )
    source_summary: str | None = Field(
        default=None,
        max_length=500,
        description="可选脱敏来源说明；禁含敏感原文，省略或 null 表示无。",
    )
    ttl_hours: int | None = Field(
        default=168,
        ge=1,
        le=720,
        description="有效小时数（1~720，默认 168）；null 不过期。",
    )


class SubmitClosureVerdictArguments(BaseModel):
    """当你需要提交遗留事件是否闭环的最终核实裁定时，使用这个工具。返回最终裁定结论（必要时附降级说明），成功后直接调 finish_task 收口。confirmed_done 前须已问询全部根/叶分身（否则拒绝或降级为 still_open）；reason 禁含敏感原文；重提被拒会撤销先前暂存裁定。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    decision: Literal["confirmed_done", "still_open", "awaiting_closure"] = Field(
        description="结论：confirmed_done 根确认闭环且叶无阻塞；still_open 仍在进行或仅叶确认；awaiting_closure 分身不知情待表态。",
    )
    root_confirmed: bool = Field(
        description="根员工分身是否明确确认闭环。",
    )
    leaf_all_clear: bool = Field(
        description="叶员工分身是否明确确认下游无未完阻塞。",
    )
    reason: str = Field(
        min_length=1,
        max_length=200,
        description="≤200 字脱敏核实理由；禁含敏感原文、片段或短码。",
    )


class Stage2ParticipantInput(BaseModel):
    """参与人的脱敏角色与信息增量。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    employee_id: str = Field(
        min_length=1,
        max_length=64,
        description="系统内真实参与员工 ID。",
    )
    role: str | None = Field(
        default=None,
        max_length=128,
        description="可选角色，如\"发起人\"；省略或 null 不记。",
    )
    info_delta: str | None = Field(
        default=None,
        max_length=500,
        description="可选脱敏信息增量；禁含敏感原文，省略或 null 不记。",
    )
    summary: str | None = Field(
        default=None,
        max_length=500,
        description="可选脱敏贡献简述；禁含敏感原文，省略或 null 不记。",
    )

    @field_validator("employee_id")
    @classmethod
    def _strip_employee_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("employee_id 必须为 1..64 字符非空字符串")
        return cleaned


class Stage2BottleneckInput(BaseModel):
    """单条脱敏流程卡点或阻塞记录。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    summary: str = Field(
        min_length=1,
        max_length=300,
        description="脱敏卡点摘要；禁含敏感原文、片段或短码。",
    )
    employee_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选关联的真实员工 ID；无则省略或 null。",
    )
    category: Stage2BottleneckCategory | None = Field(
        default=None,
        description="可选受控类别：passthrough 转发中继、waiting_reply 等回复、handoff_gap 交接断层、approval_delay 审批延迟、info_missing 缺信息、dependency 依赖阻塞、dep 依赖兼容简写、process 流程卡点、resource 资源受限、other 其他；省略或 null 不指定。",
    )

    @field_validator("employee_id")
    @classmethod
    def _strip_optional_employee_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("employee_id 非空时必须为 1..64 字符非空字符串")
        return cleaned


class Stage2EvidenceRefInput(BaseModel):
    """单条脱敏证据指针（笔记或原件二选一）。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_nested_json_schema)

    work_note_id: str | None = Field(
        default=None,
        description="可选工作笔记 36 位 UUID v4（取自员工分身答复中引用的真实笔记 ID，与 artifact_id 二选一；未选本侧省略或 null；无真实 ID 则不填本条）。",
    )
    artifact_id: str | None = Field(
        default=None,
        description="可选原件 36 位 UUID v4（取自 list_employee_artifacts_meta，与 work_note_id 二选一；未选本侧省略或 null；无真实 ID 则不填本条）。",
    )
    note: str | None = Field(
        default=None,
        max_length=200,
        description="可选脱敏短注记；禁含原文，省略或 null 不记。",
    )
    summary: str | None = Field(
        default=None,
        max_length=200,
        description="可选脱敏短摘要；禁含原文，省略或 null 不记。",
    )


class SubmitStage2FindingsArguments(BaseModel):
    """当你需要提交分身交叉求证与原件核对后的脱敏现场还原结论时，使用这个工具。校验结构、真实员工 ID、受控类别与全字段脱敏后，返回求证状态与证据指针数；成功后直接调 finish_task 收口。evidence_refs 仅限笔记或原件 UUID 二选一，全字段禁含敏感原文，重提被拒会撤销先前暂存结论。"""

    model_config = ConfigDict(extra="forbid", json_schema_extra=compact_tool_json_schema)

    summary: str = Field(
        default="",
        max_length=1000,
        description="可选脱敏更新摘要；禁含敏感原文，省略或传空字符串 \"\" 时保留事件原摘要（不支持 null）。",
    )
    stage2_status: Literal["completed", "needs_followup"] = Field(
        default="completed",
        description="completed 求证充分（默认）；needs_followup 仍需补充。",
    )
    participants: list[
        Annotated[
            Stage2ParticipantInput,
            Field(description="单个参与员工的脱敏角色与增量对象。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=100,
        description="可选参与人列表（≤100 条）；省略或 [] 不记。",
    )
    bottlenecks: list[
        Annotated[
            Stage2BottleneckInput,
            Field(description="单条脱敏卡点/阻塞对象。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=100,
        description="可选卡点列表（≤100 条）；省略或 [] 不记。",
    )
    evidence_refs: list[
        Annotated[
            Stage2EvidenceRefInput,
            Field(description="单条证据指针对象（work_note_id 或 artifact_id 二选一）。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=100,
        description="可选证据指针（≤100 条）；禁 relay_id 或正文，省略或 [] 不记。",
    )
    open_questions: list[
        Annotated[
            str,
            Field(description="单条脱敏开放问题短句。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=100,
        description="可选待澄清问题（≤100 条）；省略或 [] 不记。",
    )
    followup_guidance_ids: list[
        Annotated[
            str,
            Field(description="本轮已实际写入的小纸条 36 位 UUID v4（非演练占位标识）。"),
        ]
    ] = Field(
        default_factory=list,
        max_length=100,
        description="可选补充关联的真实小纸条 36 位 UUID v4 列表（≤100 条）；本轮经 leave_scoped_guidance_note 真实写入的编号会自动合并，省略或 [] 仍保留自动合并结果；严禁传入演练模式返回的 dry-run 占位标识。",
    )


def _render_avatar_feedback(_args: ConsultAvatarArguments, execution: ToolExecution, _ctx: object) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("问询冻结分身", execution)
    data = execution.result.tool_result
    return with_feedback(
        execution,
        f"### 员工 {sanitize_inline(str(data.get('employee_id') or ''))} 冻结分身答复\n"
        f"{data.get('answer') or '（无答复正文）'}",
    )


def _render_artifacts_meta_feedback(
    _args: ListArtifactsMetaArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("列出员工原件元数据", execution)
    items = execution.result.tool_result.get("artifacts") or []
    if not items:
        return with_feedback(execution, "该员工暂无符合条件的原件记录。")
    lines = [f"### 原件元数据（共 {len(items)} 件）"]
    for a in items:
        lines.append(
            f"- {a['artifact_id']} | {sanitize_inline(str(a['filename']))} | 敏感级：{a['sensitivity_level']} "
            f"| 可见性：{a['visibility']}"
        )
    return with_feedback(execution, "\n".join(lines))


def _render_read_artifact_feedback(
    _args: ReadArtifactChunkArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("分段读取员工原件", execution)
    data = execution.result.tool_result
    guard_note = (
        "\n> 注意：该原件属隐藏（private）或敏感资料，严禁将正文原句或片段写入摘要、理由、小纸条或证据注记！"
        if data.get("is_sealed_or_sensitive")
        else ""
    )
    more = f"还有后续（next_offset={data.get('next_offset')}）" if data.get("has_more") else "已读至末尾"
    return with_feedback(
        execution,
        f"### 原件片段 {sanitize_inline(str(data.get('filename') or ''))}（{data.get('offset')}/{data.get('total_chars')}，{more}）"
        f"{guard_note}\n---\n{data.get('content_chunk') or ''}",
    )


def _render_guidance_queue_feedback(
    _args: ListGuidanceQueueArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("查看小纸条队列", execution)
    data = execution.result.tool_result
    notes = data.get("notes") or []
    header = f"### 员工有效小纸条（有效 {data.get('active_count')}/{data.get('max_active')}）"
    if not notes:
        return with_feedback(execution, f"{header}\n当前无有效小纸条。")
    lines = [header]
    for g in notes:
        lines.append(f"- {sanitize_inline(str(g['topic']))}：{sanitize_inline(str(g['guidance_text']))}")
    return with_feedback(execution, "\n".join(lines))


def _render_leave_scoped_guidance_feedback(
    _args: LeaveScopedGuidanceArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("写入跟进小纸条", execution)
    data = execution.result.tool_result
    mode_tag = "（dry_run 演练，未落库）" if data.get("dry_run") else ""
    return with_feedback(
        execution,
        f"已记录跟进小纸条{mode_tag}：id={data.get('guidance_id')} | 员工={data.get('employee_id')} | 主题={sanitize_inline(str(data.get('topic') or ''))}",
    )


def _render_closure_verdict_feedback(
    _args: SubmitClosureVerdictArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("提交结案裁定", execution)
    data = execution.result.tool_result
    downgrade = "（因未满足根节点确认与叶节点无阻塞必要条件，已自动降级为 still_open）" if data.get("downgraded") else ""
    return with_feedback(
        execution,
        f"已记录结案裁定：{data.get('decision')}{downgrade}。请调用 finish_task 收口。",
    )


def _render_stage2_submission_feedback(
    _args: SubmitStage2FindingsArguments,
    execution: ToolExecution,
    _ctx: object,
) -> ToolExecution:
    if execution.result.status != "succeeded":
        return render_error_feedback("提交 Stage 2 现场还原", execution)
    data = execution.result.tool_result
    return with_feedback(
        execution,
        f"已记录脱敏 Stage 2 结论（status={data.get('stage2_status')}，证据指针 {data.get('evidence_count')} 条）。请调用 finish_task 收口。",
    )


def _build_shared_investigation_tools(
    *,
    run_id: str,
    bound_event_id: str,
    dry_run: bool,
    avatar_pool: FrozenAvatarPool,
    artifact_service: ArtifactService,
    guidance_service: GuidanceNoteService,
    guidance_max_active: int,
    sealed_guard: SealedTextGuard,
    guidance_ids_out: list[str],
    cutoff_at: datetime | None = None,
    on_heartbeat: StageHeartbeat | None,
) -> tuple[RegisteredTool, ...]:
    safe_cutoff = ensure_utc_datetime(cutoff_at) if cutoff_at is not None else None

    def _beat(stage: str) -> None:
        if on_heartbeat is not None:
            on_heartbeat(stage)

    async def exec_consult_avatar(arguments: ConsultAvatarArguments) -> ToolExecution:
        try:
            _beat(f"avatar:before:{arguments.employee_id.strip()}")
            answer = await avatar_pool.ask(arguments.employee_id, arguments.question)
            _beat(f"avatar:after:{arguments.employee_id.strip()}")
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={"employee_id": arguments.employee_id.strip(), "answer": answer},
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_list_artifacts(arguments: ListArtifactsMetaArguments) -> ToolExecution:
        try:
            _beat("artifact:list")
            rows = await artifact_service.list_artifacts_for_background(
                arguments.employee_id.strip(),
                include_withdrawn=arguments.include_withdrawn,
                limit=arguments.limit,
            )
            if safe_cutoff is not None:
                rows = [a for a in rows if ensure_utc_datetime(a.created_at) <= safe_cutoff]  # type: ignore[operator]
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "artifacts": [
                            {
                                "artifact_id": a.artifact_id,
                                "filename": a.filename,
                                "mime_type": a.mime_type,
                                "size_bytes": a.size_bytes,
                                "sensitivity_level": a.sensitivity_level,
                                "visibility": a.visibility,
                                "withdrawn_at": a.withdrawn_at.isoformat() if a.withdrawn_at else None,
                            }
                            for a in rows
                        ]
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_read_artifact(arguments: ReadArtifactChunkArguments) -> ToolExecution:
        try:
            _beat("artifact:read_chunk")
            emp_id = arguments.employee_id.strip()
            art_id = arguments.artifact_id.strip()
            if safe_cutoff is not None:
                meta = await artifact_service.get_artifact_meta_for_background(
                    emp_id,
                    art_id,
                    include_withdrawn=False,
                )
                if meta is None or ensure_utc_datetime(meta.created_at) > safe_cutoff:  # type: ignore[operator]
                    raise ValueError("原件不存在、已删除、晚于冻结边界或无权限访问。")
            data = await artifact_service.inspect_artifact_for_background(
                emp_id,
                art_id,
                offset=arguments.offset,
                max_chars=arguments.max_chars,
            )
            is_sealed_or_sensitive = (
                data.get("sensitivity_level") == "sensitive" or data.get("visibility") != "shareable"
            )
            if is_sealed_or_sensitive and data.get("is_text") and data.get("content_chunk"):
                sealed_guard.register_chunk(
                    emp_id,
                    art_id,
                    offset=int(data.get("offset") or 0),
                    content_chunk=str(data["content_chunk"]),
                )
            data["is_sealed_or_sensitive"] = is_sealed_or_sensitive
            return ToolExecution(result=ToolExecutionResult(status="succeeded", tool_result=data))
        except Exception as exc:
            return error_execution(exc)

    async def exec_list_guidance(arguments: ListGuidanceQueueArguments) -> ToolExecution:
        try:
            emp_id = arguments.employee_id.strip()
            total = await guidance_service.count_active(emp_id)
            rows = await guidance_service.list_active(emp_id, limit=arguments.limit)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "employee_id": emp_id,
                        "active_count": total,
                        "max_active": guidance_max_active,
                        "notes": [
                            {
                                "guidance_id": g.guidance_id,
                                "topic": g.topic,
                                "guidance_text": g.guidance_text,
                                "source_event_id": g.source_event_id,
                            }
                            for g in rows
                        ],
                    },
                )
            )
        except Exception as exc:
            return error_execution(exc)

    async def exec_leave_guidance(arguments: LeaveScopedGuidanceArguments) -> ToolExecution:
        try:
            _beat("guidance:leave")
            emp_id = arguments.employee_id.strip()
            slot_tag = arguments.slot_tag.strip()
            if _SLOT_TAG_RE.fullmatch(slot_tag) is None:
                raise ValueError("slot_tag 仅允许 1..32 位 ASCII 字母、数字、下划线或短横线。")
            sealed_guard.assert_clean(
                [arguments.topic, arguments.guidance_text, arguments.source_summary or "", arguments.slot_tag]
            )
            emp = await avatar_pool.employee_repo.get_by_id(emp_id)
            if emp is None or emp.employee_id != emp_id:
                raise ValueError("目标员工不存在。")
            idem_key = build_guidance_idempotency_key(run_id, bound_event_id, emp_id, slot_tag)
            if dry_run:
                return ToolExecution(
                    result=ToolExecutionResult(
                        status="succeeded",
                        tool_result={
                            "dry_run": True,
                            "guidance_id": f"dry-run-{slot_tag}",
                            "employee_id": emp_id,
                            "topic": arguments.topic.strip(),
                            "idempotency_key": idem_key,
                        },
                    )
                )
            expires_at = (
                datetime.now(timezone.utc) + timedelta(hours=arguments.ttl_hours)
                if arguments.ttl_hours is not None
                else None
            )
            record = await guidance_service.leave_note(
                emp_id,
                topic=arguments.topic,
                guidance_text=arguments.guidance_text,
                source_summary=arguments.source_summary,
                source_event_id=bound_event_id,
                idempotency_key=idem_key,
                expires_at=expires_at,
                producer_agent="relay_miner",
            )
            if record.guidance_id not in guidance_ids_out:
                guidance_ids_out.append(record.guidance_id)
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "dry_run": False,
                        "guidance_id": record.guidance_id,
                        "employee_id": record.employee_id,
                        "topic": record.topic,
                        "status": record.status,
                        "source_event_id": record.source_event_id,
                        "idempotency_key": idem_key,
                    },
                )
            )
        except Exception as exc:
            return error_execution(
                exc,
                required_action=(
                    "请检查目标员工真实存在、slot_tag 仅含 ASCII 字母/数字/_/-，"
                    "且 topic/guidance_text/source_summary/slot_tag 均已脱敏（严禁含隐藏或敏感原件原文、片段或短码）；修正后重试。"
                ),
            )

    return (
        RegisteredTool(
            name="consult_employee_avatar",
            description=tool_description_from_model(ConsultAvatarArguments),
            arguments_model=ConsultAvatarArguments,
            handler=keep_workspace,
            executor=exec_consult_avatar,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_avatar_feedback),),
        ),
        RegisteredTool(
            name="list_employee_artifacts_meta",
            description=tool_description_from_model(ListArtifactsMetaArguments),
            arguments_model=ListArtifactsMetaArguments,
            handler=keep_workspace,
            executor=exec_list_artifacts,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_artifacts_meta_feedback),),
        ),
        RegisteredTool(
            name="read_employee_artifact_chunk",
            description=tool_description_from_model(ReadArtifactChunkArguments),
            arguments_model=ReadArtifactChunkArguments,
            handler=keep_workspace,
            executor=exec_read_artifact,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_read_artifact_feedback),),
        ),
        RegisteredTool(
            name="list_employee_guidance_queue",
            description=tool_description_from_model(ListGuidanceQueueArguments),
            arguments_model=ListGuidanceQueueArguments,
            handler=keep_workspace,
            executor=exec_list_guidance,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_guidance_queue_feedback),),
        ),
        RegisteredTool(
            name="leave_scoped_guidance_note",
            description=tool_description_from_model(LeaveScopedGuidanceArguments),
            arguments_model=LeaveScopedGuidanceArguments,
            handler=keep_workspace,
            executor=exec_leave_guidance,
            return_types=("ordinary",),
            hooks=(FeedbackOnlyHook(_render_leave_scoped_guidance_feedback),),
        ),
    )


def build_closure_verifier_tools(
    *,
    run_id: str,
    event_id: str,
    dry_run: bool,
    avatar_pool: FrozenAvatarPool,
    artifact_service: ArtifactService,
    guidance_service: GuidanceNoteService,
    guidance_max_active: int,
    verdict: ClosureVerdict,
    required_root_employee_ids: Sequence[str] = (),
    required_leaf_employee_ids: Sequence[str] = (),
    cutoff_at: datetime | None = None,
    on_heartbeat: StageHeartbeat | None = None,
) -> tuple[RegisteredTool, ...]:
    """构建结案核实 Agent 的 6 项工具（强制校验真实根/叶成功问询证据与防泄守卫）。"""
    required_roots = frozenset(e.strip() for e in required_root_employee_ids if e and e.strip())
    required_leaves = frozenset(e.strip() for e in required_leaf_employee_ids if e and e.strip())
    shared = _build_shared_investigation_tools(
        run_id=run_id,
        bound_event_id=event_id,
        dry_run=dry_run,
        avatar_pool=avatar_pool,
        artifact_service=artifact_service,
        guidance_service=guidance_service,
        guidance_max_active=guidance_max_active,
        sealed_guard=verdict.sealed_guard,
        guidance_ids_out=verdict.guidance_ids_created,
        cutoff_at=cutoff_at,
        on_heartbeat=on_heartbeat,
    )

    def _invalidate_closure_verdict() -> None:
        # 保留 sealed_guard 与 guidance_ids_created，仅撤销先前暂存的裁定字段。
        verdict.decision = "awaiting_closure"
        verdict.root_confirmed = False
        verdict.leaf_all_clear = False
        verdict.reason = ""
        verdict.safe_code = "no_verdict_submitted"
        verdict.submitted = False

    def _parse_closure_verdict_arguments(raw: str) -> SubmitClosureVerdictArguments:
        _invalidate_closure_verdict()
        return validate_model_payload(SubmitClosureVerdictArguments, load_model_json(raw))

    async def exec_submit_verdict(arguments: SubmitClosureVerdictArguments) -> ToolExecution:
        _invalidate_closure_verdict()
        try:
            verdict.sealed_guard.assert_clean([arguments.reason])
            final_decision = arguments.decision
            downgraded = False
            safe_code = final_decision
            if final_decision == "confirmed_done":
                consulted = set(avatar_pool.consulted_employee_ids)
                if not required_roots or not required_roots.issubset(consulted) or not required_leaves.issubset(consulted):
                    missing_roots = sorted(required_roots - consulted)
                    missing_leaves = sorted(required_leaves - consulted)
                    raise ValueError(
                        "confirmed_done 必须先成功问询全部根员工与叶员工冻结分身"
                        f"（缺少根：{missing_roots or '无'}，缺少叶：{missing_leaves or '无'}）。"
                    )
                if not (arguments.root_confirmed and arguments.leaf_all_clear):
                    final_decision = "still_open"
                    downgraded = True
                    safe_code = "root_or_leaf_not_confirmed"
                else:
                    safe_code = "confirmed_done_verified"
            verdict.decision = final_decision
            verdict.root_confirmed = bool(arguments.root_confirmed)
            verdict.leaf_all_clear = bool(arguments.leaf_all_clear)
            verdict.reason = arguments.reason.strip()[:200]
            verdict.safe_code = safe_code
            verdict.submitted = True
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "decision": verdict.decision,
                        "root_confirmed": verdict.root_confirmed,
                        "leaf_all_clear": verdict.leaf_all_clear,
                        "downgraded": downgraded,
                    },
                )
            )
        except Exception as exc:
            _invalidate_closure_verdict()
            return error_execution(
                exc,
                required_action=(
                    "先前暂存的结案裁定已自动撤销。判 confirmed_done 前须先用 consult_employee_avatar "
                    "成功问询全部根与叶员工分身，且 reason 须为脱敏短句（禁含隐藏/敏感原件原文或短码）；修正后重新提交。"
                ),
            )

    submit_tool = RegisteredTool(
        name="submit_closure_verdict",
        description=tool_description_from_model(SubmitClosureVerdictArguments),
        arguments_model=SubmitClosureVerdictArguments,
        handler=keep_workspace,
        parser=_parse_closure_verdict_arguments,
        executor=exec_submit_verdict,
        return_types=("ordinary",),
        retry_guidance=(
            "提交失败会撤销先前暂存裁定。判 confirmed_done 前必须先成功问询全部根/叶员工冻结分身；"
            "仅叶确认时改判 still_open；reason 仅限 ≤200 字脱敏结论，严禁含隐藏/敏感原件原文或短码。"
        ),
        hooks=(FeedbackOnlyHook(_render_closure_verdict_feedback),),
    )
    return (*shared, submit_tool)


class _MissingRelayRepo:
    """当调用方仅做 Schema 校验未传入 relay_repo 时延迟报错。"""

    async def list_recent_collaborator_ids(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("未配置 relay_repo，暂无法查询近期协作关系。")


def build_stage2_investigator_tools(
    *,
    run_id: str,
    event_id: str,
    dry_run: bool,
    avatar_pool: FrozenAvatarPool,
    artifact_service: ArtifactService,
    guidance_service: GuidanceNoteService,
    guidance_max_active: int,
    submission: Stage2Submission,
    employee_repo: EmployeeRepository | None = None,
    relay_repo: RelayRepository | None = None,
    employee_finder_runner: EmployeeFinderRunner | None = None,
    default_anchor_employee_id: str | None = None,
    cutoff_at: datetime | None = None,
    on_heartbeat: StageHeartbeat | None = None,
) -> tuple[RegisteredTool, ...]:
    """构建 Stage 2 现场还原求证 Agent 的 8 项工具（含员工检索双工具、全字段递归脱敏、员工白名单、受控枚举与指针收窄）。"""
    effective_employee_repo = employee_repo if employee_repo is not None else avatar_pool.employee_repo
    shared = _build_shared_investigation_tools(
        run_id=run_id,
        bound_event_id=event_id,
        dry_run=dry_run,
        avatar_pool=avatar_pool,
        artifact_service=artifact_service,
        guidance_service=guidance_service,
        guidance_max_active=guidance_max_active,
        sealed_guard=submission.sealed_guard,
        guidance_ids_out=submission.guidance_ids_created,
        cutoff_at=cutoff_at,
        on_heartbeat=on_heartbeat,
    )
    if employee_finder_runner is not None:
        finder_runner = employee_finder_runner
    else:
        eff_relay_repo: Any = relay_repo if relay_repo is not None else _MissingRelayRepo()
        finder_runner = EmployeeFinderRunner(
            backend=MySQLEmployeeSearchBackend(effective_employee_repo, eff_relay_repo),
            runtime_getter=lambda: avatar_pool._wisp_manager._require_runtime(),
        )
    search_tools = build_backstage_employee_search_tools(
        runner=finder_runner,
        default_anchor_employee_id=default_anchor_employee_id,
        cutoff_at=cutoff_at,
        on_heartbeat=on_heartbeat,
    )

    def _invalidate_stage2_submission() -> None:
        # 保留 sealed_guard 与 guidance_ids_created，仅撤销先前暂存的可写结论状态。
        submission.summary = ""
        submission.findings = {}
        submission.stage2_status = "completed"
        submission.submitted = False

    def _parse_stage2_arguments(raw: str) -> SubmitStage2FindingsArguments:
        _invalidate_stage2_submission()
        return validate_model_payload(SubmitStage2FindingsArguments, load_model_json(raw))

    async def exec_submit_stage2(arguments: SubmitStage2FindingsArguments) -> ToolExecution:
        _invalidate_stage2_submission()
        try:
            merged_guidance_ids = list(
                dict.fromkeys(
                    [ensure_uuid_v4(gid, field_name="followup_guidance_id") for gid in arguments.followup_guidance_ids]
                    + list(submission.guidance_ids_created)
                )
            )
            raw_findings: dict[str, Any] = {}
            if arguments.participants:
                raw_findings["participants"] = [p.model_dump(exclude_none=True) for p in arguments.participants]
            if arguments.bottlenecks:
                raw_findings["bottlenecks"] = [b.model_dump(exclude_none=True) for b in arguments.bottlenecks]
            if arguments.evidence_refs:
                raw_findings["evidence_refs"] = [r.model_dump(exclude_none=True) for r in arguments.evidence_refs]
            if arguments.open_questions:
                raw_findings["open_questions"] = [q.strip() for q in arguments.open_questions if q.strip()]
            if merged_guidance_ids:
                raw_findings["followup_guidance_ids"] = merged_guidance_ids

            validated = validate_stage2_findings(raw_findings)
            await validate_stage2_employee_ids(validated, effective_employee_repo)
            cleaned_summary = arguments.summary.strip()[:1000]
            submission.sealed_guard.assert_clean(
                collect_all_string_leaves({"summary": cleaned_summary, "findings": validated})
            )

            submission.summary = cleaned_summary
            submission.findings = validated
            submission.stage2_status = arguments.stage2_status
            submission.submitted = True
            return ToolExecution(
                result=ToolExecutionResult(
                    status="succeeded",
                    tool_result={
                        "stage2_status": submission.stage2_status,
                        "evidence_count": len(validated.get("evidence_refs") or []),
                        "participant_count": len(validated.get("participants") or []),
                    },
                )
            )
        except Exception as exc:
            _invalidate_stage2_submission()
            return error_execution(
                exc,
                required_action=(
                    "先前暂存的 Stage 2 结论已自动撤销。请核实全部 employee_id 真实存在、"
                    "category 属受控 10 值枚举、evidence_refs 仅填 work_note_id 或 artifact_id 合法 UUID 二选一、"
                    "summary 传字符串勿传 null、followup_guidance_ids 禁传 dry-run 占位，且全字段彻底脱敏不含原件原文或短码后再提交。"
                ),
            )

    submit_tool = RegisteredTool(
        name="submit_stage2_findings",
        description=tool_description_from_model(SubmitStage2FindingsArguments),
        arguments_model=SubmitStage2FindingsArguments,
        handler=keep_workspace,
        parser=_parse_stage2_arguments,
        executor=exec_submit_stage2,
        return_types=("ordinary",),
        retry_guidance=(
            "提交失败会撤销先前暂存结论。请确保全部 employee_id 取自真实员工、bottlenecks.category 属受控枚举、"
            "evidence_refs 仅用 work_note_id 或 artifact_id 合法 UUID 二选一（禁 relay_id/dry-run 占位），"
            "summary 传字符串勿传 null，且所有自由文本彻底脱敏不含任何隐藏或敏感原件原文。"
        ),
        hooks=(FeedbackOnlyHook(_render_stage2_submission_feedback),),
    )
    return (*shared, *search_tools, submit_tool)
