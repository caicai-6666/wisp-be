"""5 张 wisp_* 业务表领域实体、结果对象与校验工具。"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

EmployeeStatus = Literal["active", "inactive", "suspended"]
ArtifactSensitivity = Literal["unclassified", "public", "internal", "sensitive"]
ArtifactApprovalStatus = Literal["pending", "approved", "rejected"]
NoteVisibility = Literal["private", "shareable"]
RelayIntent = Literal["ask", "notify", "handoff", "reply", "close"]
OutboundRelayIntent = Literal["ask", "notify", "handoff"]
RelayStatus = Literal[
    "pending_owner_review",
    "waiting_reply",
    "answered_direct",
    "answered_confirmed",
    "closed",
]
GuidanceStatus = Literal["active", "consumed", "dismissed"]

VALID_EMPLOYEE_STATUSES = frozenset({"active", "inactive", "suspended"})
VALID_SENSITIVITY_LEVELS = frozenset({"unclassified", "public", "internal", "sensitive"})
VALID_APPROVAL_STATUSES = frozenset({"pending", "approved", "rejected"})
VALID_NOTE_VISIBILITIES = frozenset({"private", "shareable"})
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
VALID_GUIDANCE_STATUSES = frozenset({"active", "consumed", "dismissed"})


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
    approval_status: ArtifactApprovalStatus
    withdrawn_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class WorkNoteRecord:
    note_id: str
    employee_id: str
    source_task_id: str | None
    source_message_id: str | None
    idempotency_key: str
    category: str
    content: str
    tags: tuple[str, ...]
    visibility: NoteVisibility
    supersedes_note_id: str | None
    withdrawn_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime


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
