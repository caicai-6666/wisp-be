"""11 张 wisp_* 业务表领域实体、结果对象与校验工具。"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

EmployeeStatus = Literal["active", "inactive", "suspended"]
ArtifactSensitivity = Literal["unclassified", "public", "internal", "sensitive"]
ArtifactVisibility = Literal["private", "shareable"]
ArtifactRenderStatus = Literal["skipped", "pending", "ready", "unsupported", "failed"]
NoteVisibility = Literal["private", "shareable"]
WorkNoteEditMode = Literal[
    "replace_lines",
    "insert_before",
    "insert_after",
    "delete_lines",
    "replace_snippet",
    "update_meta",
]
ReferenceType = Literal["artifact", "work_note", "relay"]
ReferenceSource = Literal["viewed", "chat_cited", "relay_received"]
RelayIntent = Literal["ask", "notify", "handoff", "reply", "close"]
OutboundRelayIntent = Literal["ask", "notify", "handoff"]
RelayStatus = Literal[
    "pending_owner_review",
    "waiting_reply",
    "answered_direct",
    "answered_confirmed",
    "closed",
]
GuidanceStatus = Literal["pending", "in_progress", "done", "failed", "expired"]
EventStatus = Literal["open", "awaiting_closure", "done", "merged"]
Stage2Status = Literal["pending", "skipped", "completed", "needs_followup"]
Stage2BottleneckCategory = Literal[
    "passthrough",
    "waiting_reply",
    "handoff_gap",
    "approval_delay",
    "info_missing",
    "dependency",
    "dep",
    "process",
    "resource",
    "other",
]
EventItemRole = Literal["root_seed", "intermediate", "leaf", "branch", "merge_join", "followup"]
EventEdgeType = Literal["continue", "branch", "reply_back", "merge_join", "indirect_handoff"]
EventEdgeLinkBasis = Literal[
    "explicit_parent_id",
    "same_correlation",
    "llm_inferred",
    "work_note_backed",
    "legacy_backfill",
]

VALID_EMPLOYEE_STATUSES = frozenset({"active", "inactive", "suspended"})
VALID_SENSITIVITY_LEVELS = frozenset({"unclassified", "public", "internal", "sensitive"})
VALID_ARTIFACT_VISIBILITIES = frozenset({"private", "shareable"})
VALID_ARTIFACT_RENDER_STATUSES = frozenset({"skipped", "pending", "ready", "unsupported", "failed"})
VALID_NOTE_VISIBILITIES = frozenset({"private", "shareable"})
VALID_WORK_NOTE_EDIT_MODES = frozenset(
    {
        "replace_lines",
        "insert_before",
        "insert_after",
        "delete_lines",
        "replace_snippet",
        "update_meta",
    }
)
VALID_REFERENCE_TYPES = frozenset({"artifact", "work_note", "relay"})
VALID_REFERENCE_SOURCES = frozenset({"viewed", "chat_cited", "relay_received"})
VALID_OUTBOUND_INTENTS = frozenset({"ask", "notify", "handoff"})
VALID_RELAY_STATUSES = frozenset(
    {
        "pending_owner_review",
        "waiting_reply",
        "answered_direct",
        "answered_confirmed",
        "closed",
    }
)
VALID_GUIDANCE_STATUSES = frozenset({"pending", "in_progress", "done", "failed", "expired"})
OPEN_GUIDANCE_STATUSES = frozenset({"pending", "in_progress"})
VALID_EVENT_STATUSES = frozenset({"open", "awaiting_closure", "done", "merged"})
VALID_STAGE2_STATUSES = frozenset({"pending", "skipped", "completed", "needs_followup"})
VALID_STAGE2_BOTTLENECK_CATEGORIES = frozenset(
    {
        "passthrough",
        "waiting_reply",
        "handoff_gap",
        "approval_delay",
        "info_missing",
        "dependency",
        "dep",
        "process",
        "resource",
        "other",
    }
)
VALID_EVENT_ITEM_ROLES = frozenset({"root_seed", "intermediate", "leaf", "branch", "merge_join", "followup"})
VALID_EVENT_EDGE_TYPES = frozenset({"continue", "branch", "reply_back", "merge_join", "indirect_handoff"})
VALID_EVENT_EDGE_LINK_BASES = frozenset(
    {"explicit_parent_id", "same_correlation", "llm_inferred", "work_note_backed", "legacy_backfill"}
)


def ensure_uuid_v4(value: str, *, field_name: str = "id") -> str:
    """校验并返回规范小写 RFC 4122 v4 UUID 字符串。"""
    if not isinstance(value, str):
        raise ValueError(f"{field_name} 必须是字符串")
    try:
        parsed = uuid.UUID(value)
    except ValueError as exc:
        raise ValueError(f"{field_name} 不是合法 UUID") from exc
    if parsed.version != 4 or str(parsed) != value:
        raise ValueError(f"{field_name} 必须是规范小写 RFC 4122 v4 UUID")
    return value


def new_uuid_v4() -> str:
    """生成规范小写 RFC 4122 v4 UUID。"""
    return str(uuid.uuid4())


def ensure_utc_datetime(value: datetime | None) -> datetime | None:
    """统一将数据库返回的 DATETIME(6) 归一为 UTC aware datetime。"""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def dump_json_list(items: list[str] | tuple[str, ...] | None) -> str:
    """将字符串序列规范化序列化为合法 JSON 数组（适配 MySQL 8 JSON 无字面默认值约束）。"""
    if items is None:
        return "[]"
    return json.dumps(list(items), ensure_ascii=False)


def parse_json_list(raw: Any) -> tuple[str, ...]:
    """解析数据库 JSON 列返回值，统一输出不可变字符串元组。"""
    if raw is None:
        return ()
    data = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    if not isinstance(data, list):
        raise ValueError("JSON 数组列格式异常")
    return tuple(str(item) for item in data)


def dump_json_object(data: dict[str, Any] | None) -> str:
    """将字典规范化序列化为合法 JSON 对象（适配 MySQL 8 JSON 无字面默认值约束）。"""
    if data is None:
        return "{}"
    if not isinstance(data, dict):
        raise ValueError("JSON 对象字段必须为 dict")
    return json.dumps(data, ensure_ascii=False, allow_nan=False)


def parse_json_object(raw: Any) -> dict[str, Any]:
    """解析数据库 JSON 对象列返回值，统一输出字典。"""
    if raw is None:
        return {}
    data = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    if not isinstance(data, dict):
        raise ValueError("JSON 对象列格式异常")
    return dict(data)


def to_mysql_utc_naive(value: datetime) -> datetime:
    """统一将 datetime 归一为无 tzinfo 的 UTC 时间，用于 MySQL DATETIME(6) 绑定比较。"""
    utc_dt = ensure_utc_datetime(value)
    assert utc_dt is not None
    return utc_dt.replace(tzinfo=None)


@dataclass(frozen=True)
class EmployeeRecord:
    employee_id: str
    display_name: str
    aliases: tuple[str, ...]
    department: str
    title: str
    auth_subject: str
    wisp_tree_id: str
    voice_dnd: bool
    status: EmployeeStatus
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ArtifactRecord:
    artifact_id: str
    employee_id: str
    storage_uri: str
    filename: str
    mime_type: str
    size_bytes: int
    sha256: str
    sensitivity_level: ArtifactSensitivity
    visibility: ArtifactVisibility
    withdrawn_at: datetime | None
    created_at: datetime
    updated_at: datetime
    owner_display_name: str = ""
    owner_department: str = ""
    render_status: ArtifactRenderStatus = "skipped"
    rendered_storage_uri: str | None = None
    rendered_mime_type: str | None = None
    rendered_size_bytes: int | None = None
    rendered_sha256: str | None = None
    rendered_page_count: int | None = None
    render_workflow_id: str | None = None
    render_gap_id: str | None = None
    render_error_code: str | None = None
    rendered_at: datetime | None = None


@dataclass(frozen=True)
class WorkNoteRecord:
    note_id: str
    employee_id: str
    source_task_id: str | None
    source_message_id: str | None
    idempotency_key: str
    category: str
    relative_path: str
    title: str
    description: str
    sha256: str
    size_bytes: int
    line_count: int
    tags: tuple[str, ...]
    visibility: NoteVisibility
    supersedes_note_id: str | None
    withdrawn_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime
    owner_display_name: str = ""
    owner_department: str = ""
    content: str = ""

    @property
    def owner_employee_id(self) -> str:
        return self.employee_id


@dataclass(frozen=True)
class WorkNoteSlice:
    note: WorkNoteRecord
    start_line: int
    end_line: int
    total_lines: int
    has_more: bool
    lines: tuple[tuple[int, str], ...]
    raw_text: str


@dataclass(frozen=True)
class WorkNoteSearchHit:
    note: WorkNoteRecord
    matches: tuple[tuple[int, str], ...]
    matched_in_meta: bool


@dataclass(frozen=True)
class ExternalReferenceRecord:
    employee_id: str
    ref_type: ReferenceType
    ref_id: str
    source: ReferenceSource
    created_at: datetime
    last_referenced_at: datetime


@dataclass(frozen=True)
class ChatTurnCitationRecord:
    employee_id: str
    task_id: str
    ref_type: ReferenceType
    ref_id: str
    position: int
    created_at: datetime


@dataclass(frozen=True)
class RelayRecord:
    relay_id: str
    correlation_id: str
    parent_relay_id: str | None
    from_employee_id: str
    to_employee_id: str
    intent: RelayIntent
    hop_count: int
    no_reply_needed: bool
    status: RelayStatus
    summary: str
    expected_items: tuple[str, ...]
    reply_summary: str | None
    cited_note_ids: tuple[str, ...]
    owner_notified_at: datetime | None
    voice_reminded_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime
    cited_artifact_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class GuidanceProgressEntry:
    at: str
    status: str
    note: str


@dataclass(frozen=True)
class GuidancePatrolSummary:
    expired_by_ttl: int
    expired_by_max_reminders: int
    total_expired: int
    due_count: int
    open_count: int


@dataclass(frozen=True)
class GuidanceNoteRecord:
    guidance_id: str
    employee_id: str
    topic: str
    guidance_text: str
    source_summary: str | None
    status: GuidanceStatus
    expires_at: datetime | None
    consumed_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime
    source_event_id: str | None = None
    idempotency_key: str | None = None
    producer_agent: str = "frozen_avatar"
    priority: int = 50
    dedup_key: str | None = None
    remind_interval_hours: int = 12
    max_reminders: int = 3
    remind_count: int = 0
    next_remind_at: datetime | None = None
    last_reminded_at: datetime | None = None
    last_wisp_updated_at: datetime | None = None
    progress_notes: tuple[GuidanceProgressEntry, ...] = ()
    resolution_summary: str | None = None


@dataclass(frozen=True)
class EventRecord:
    event_id: str
    title: str
    status: EventStatus
    merged_into_event_id: str | None
    summary: str
    participant_ids: tuple[str, ...]
    root_employee_ids: tuple[str, ...]
    leaf_employee_ids: tuple[str, ...]
    stage2_status: Stage2Status
    stage2_findings: dict[str, Any]
    closure_check: dict[str, Any]
    closed_at: datetime | None
    creation_idempotency_key: str | None
    ontology_synced_version: int
    first_relay_at: datetime | None
    last_relay_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class EventItemRecord:
    event_id: str
    relay_id: str
    role_in_event: EventItemRole
    hop_order: int
    claimed_by_run_id: str | None
    claimed_at: datetime


@dataclass(frozen=True)
class EventItemInput:
    relay_id: str
    role_in_event: EventItemRole = "intermediate"
    hop_order: int = 0


@dataclass(frozen=True)
class EventEdgeInput:
    parent_relay_id: str
    child_relay_id: str
    edge_type: EventEdgeType = "continue"
    link_basis: EventEdgeLinkBasis = "llm_inferred"
    evidence_note_id: str | None = None
    reason: str = ""


@dataclass(frozen=True)
class EventEdgeRecord:
    event_id: str
    parent_relay_id: str
    child_relay_id: str
    edge_type: EventEdgeType
    link_basis: EventEdgeLinkBasis
    evidence_note_id: str | None
    reason: str
    claimed_by_run_id: str | None
    created_at: datetime


@dataclass(frozen=True)
class EventTopology:
    event_id: str
    root_relay_ids: tuple[str, ...]
    open_tip_relay_ids: tuple[str, ...]
    node_depths: dict[str, int]
    edges: tuple[EventEdgeRecord, ...]
    participant_ids: tuple[str, ...]
    root_employee_ids: tuple[str, ...]
    leaf_employee_ids: tuple[str, ...]


@dataclass(frozen=True)
class RelaySeedSummary:
    relay_id: str
    correlation_id: str
    parent_relay_id: str | None
    from_employee_id: str
    to_employee_id: str
    intent: RelayIntent
    status: RelayStatus
    summary: str
    reply_summary: str | None
    hop_count: int
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class WindowRelayItem:
    relay: RelayRecord
    direction: Literal["inbound", "outbound"]
    claimed_event_ids: tuple[str, ...]


@dataclass(frozen=True)
class EventCommitResult:
    event: EventRecord
    items: tuple[EventItemRecord, ...]
    deduplicated: bool = False
    reopened: bool = False
    edges: tuple[EventEdgeRecord, ...] = ()


class Stage2ParticipantModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    employee_id: str = Field(min_length=1, max_length=64)
    role: str | None = Field(default=None, max_length=128)
    info_delta: str | None = Field(default=None, max_length=500)
    summary: str | None = Field(default=None, max_length=500)

    @field_validator("employee_id")
    @classmethod
    def _validate_employee_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("employee_id 必须为 1..64 字符非空字符串")
        return cleaned


class Stage2BottleneckModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    summary: str = Field(min_length=1, max_length=300)
    employee_id: str | None = Field(default=None, max_length=64)
    category: Stage2BottleneckCategory | None = Field(default=None)

    @field_validator("employee_id")
    @classmethod
    def _validate_optional_employee_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("employee_id 非空时必须为 1..64 字符非空字符串")
        return cleaned


class Stage2EvidenceRefModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    work_note_id: str | None = None
    artifact_id: str | None = None
    note: str | None = Field(default=None, max_length=200)
    summary: str | None = Field(default=None, max_length=200)

    @model_validator(mode="after")
    def _validate_pointers(self) -> "Stage2EvidenceRefModel":
        provided = [
            fname for fname in ("work_note_id", "artifact_id") if getattr(self, fname) is not None
        ]
        if len(provided) != 1:
            raise ValueError("evidence_refs 项必须且仅能包含 work_note_id 或 artifact_id 之一")
        fname = provided[0]
        setattr(self, fname, ensure_uuid_v4(getattr(self, fname), field_name=fname))
        return self


class Stage2FindingsModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    participants: list[Stage2ParticipantModel] | None = Field(default=None, max_length=100)
    bottlenecks: list[str | Stage2BottleneckModel] | None = Field(default=None, max_length=100)
    evidence_refs: list[Stage2EvidenceRefModel] | None = Field(default=None, max_length=100)
    open_questions: list[str] | None = Field(default=None, max_length=100)
    followup_guidance_ids: list[str] | None = Field(default=None, max_length=100)

    @field_validator("bottlenecks")
    @classmethod
    def _validate_bottlenecks(
        cls,
        value: list[str | Stage2BottleneckModel] | None,
    ) -> list[str | Stage2BottleneckModel] | None:
        if value is None:
            return None
        normalized: list[str | Stage2BottleneckModel] = []
        for item in value:
            if isinstance(item, str):
                cleaned = item.strip()
                if not cleaned or len(cleaned) > 300:
                    raise ValueError("bottlenecks 字符串项长度必须在 1..300 之间")
                normalized.append(cleaned)
            else:
                normalized.append(item)
        return normalized

    @field_validator("open_questions")
    @classmethod
    def _validate_open_questions(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        normalized: list[str] = []
        for item in value:
            cleaned = item.strip()
            if not cleaned or len(cleaned) > 300:
                raise ValueError("open_questions 项长度必须在 1..300 之间")
            normalized.append(cleaned)
        return normalized

    @field_validator("followup_guidance_ids")
    @classmethod
    def _validate_followup_guidance_ids(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return [ensure_uuid_v4(gid, field_name="followup_guidance_id") for gid in value]


def validate_stage2_findings(data: dict[str, Any] | None) -> dict[str, Any]:
    """对 stage2_findings 执行白名单结构校验（拦截原件正文与未授权嵌套键，不替代自由文本语义脱敏）。"""
    if data is None or data == {}:
        return {}
    if not isinstance(data, dict):
        raise ValueError("stage2_findings 必须为字典对象")
    try:
        model = Stage2FindingsModel.model_validate(data)
    except ValidationError:
        raise ValueError(
            "stage2_findings 结构不合法：仅允许脱敏结构摘要与 ID 证据指针，禁止写入原件正文或未授权字段。"
        ) from None
    return model.model_dump(exclude_none=True)


@dataclass(frozen=True)
class EmployeePinRecord:
    pin_id: str
    employee_id: str
    pin_hash: str
    one_time: bool
    expires_at: datetime | None
    used_at: datetime | None
    revoked_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class CreateWorkNoteResult:
    note: WorkNoteRecord
    deduplicated: bool


@dataclass(frozen=True)
class WithdrawResult:
    record_id: str
    withdrawn_at: datetime
    version: int
    no_change: bool


@dataclass(frozen=True)
class CorrectWorkNoteResult:
    previous_note: WorkNoteRecord
    new_note: WorkNoteRecord


@dataclass(frozen=True)
class ResolveRelayResult:
    relay: RelayRecord
    no_change: bool


@dataclass(frozen=True)
class VoiceReminderClaimResult:
    claimed: bool
    reason: str
    relay: RelayRecord | None = None
