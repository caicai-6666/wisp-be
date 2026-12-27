"""分身小纸条接口 Schema。"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class GuidanceNoteResponse(BaseModel):
    guidance_id: str
    topic: str
    guidance_text: str
    source_summary: str | None = None
    status: str
    expires_at: datetime | None = None
    consumed_at: datetime | None = None
    version: int
    created_at: datetime
    updated_at: datetime


class DismissGuidanceNoteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1)
