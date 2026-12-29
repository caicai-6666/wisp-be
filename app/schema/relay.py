"""跨同事协同待办接口 Schema。"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class RelayResponse(BaseModel):
    relay_id: str
    correlation_id: str
    parent_relay_id: str | None = None
    counterpart_name: str
    direction: str
    intent: str
    hop_count: int
    no_reply_needed: bool
    status: str
    summary: str
    expected_items: list[str]
    reply_summary: str | None = None
    cited_note_ids: list[str]
    cited_artifact_ids: list[str] = Field(default_factory=list)
    owner_notified_at: datetime | None = None
    voice_reminded_at: datetime | None = None
    version: int
    created_at: datetime
    updated_at: datetime


class ConfirmReplyRelayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reply_summary: str = Field(min_length=1, max_length=2000)
    expected_version: int = Field(ge=1)
    cited_note_ids: list[str] = Field(default_factory=list, max_length=50)
    cited_artifact_ids: list[str] = Field(default_factory=list, max_length=20)


class CloseRelayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1)


class ResolveRelayResponse(BaseModel):
    relay: RelayResponse
    no_change: bool
