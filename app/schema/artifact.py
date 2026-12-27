"""原件上传与审批接口 Schema。"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ArtifactResponse(BaseModel):
    artifact_id: str
    filename: str
    mime_type: str
    size_bytes: int
    sha256: str
    sensitivity_level: str
    approval_status: str
    withdrawn_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class ArtifactUploadResponse(BaseModel):
    artifact: ArtifactResponse
    attachment_type: Literal["images", "audio", "video"] | None = None
    supplemental_entry: str


class WithdrawArtifactResponse(BaseModel):
    artifact: ArtifactResponse
    no_change: bool


class ApproveArtifactRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner_employee_id: str = Field(min_length=1, max_length=64)
    target_status: Literal["approved", "rejected"]
