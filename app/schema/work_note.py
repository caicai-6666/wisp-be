"""工作笔记接口 Schema。"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class WorkNoteResponse(BaseModel):
    note_id: str
    owner_employee_id: str
    owner_display_name: str
    owner_department: str
    category: str
    relative_path: str
    title: str
    description: str
    sha256: str
    size_bytes: int
    line_count: int
    content: str = ""
    tags: list[str]
    visibility: Literal["private", "shareable"]
    supersedes_note_id: str | None = None
    withdrawn_at: datetime | None = None
    version: int
    created_at: datetime
    updated_at: datetime


class UpdateNoteVisibilityRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    visibility: Literal["private", "shareable"]
    expected_version: int = Field(ge=1)


class CorrectNoteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    corrected_content: str = Field(min_length=1, max_length=4000)
    expected_version: int = Field(ge=1)
    idempotency_key: str | None = Field(default=None, max_length=128)
    visibility: Literal["private", "shareable"] | None = None
    category: str | None = Field(default=None, max_length=64)
    tags: list[str] | None = Field(default=None, max_length=20)


class CorrectNoteResponse(BaseModel):
    previous_note: WorkNoteResponse
    new_note: WorkNoteResponse


class WithdrawNoteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1)


class WithdrawNoteResponse(BaseModel):
    note_id: str
    withdrawn_at: datetime
    version: int
    no_change: bool
