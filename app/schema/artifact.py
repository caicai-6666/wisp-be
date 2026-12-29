"""原件上传、透明度切换、全公司公开检索、物理删除与分段只读预览 Schema。"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict

from app.model import ArtifactRenderStatus, ArtifactVisibility


class ArtifactResponse(BaseModel):
    artifact_id: str
    owner_employee_id: str
    owner_display_name: str
    owner_department: str
    filename: str
    mime_type: str
    size_bytes: int
    sha256: str
    sensitivity_level: str
    visibility: ArtifactVisibility
    render_status: ArtifactRenderStatus = "skipped"
    rendered_mime_type: str | None = None
    rendered_size_bytes: int | None = None
    rendered_sha256: str | None = None
    rendered_page_count: int | None = None
    render_gap_id: str | None = None
    render_error_code: str | None = None
    rendered_at: datetime | None = None
    deleted_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class ArtifactUploadResponse(BaseModel):
    artifact: ArtifactResponse
    attachment_type: Literal["images", "audio", "video"] | None = None
    supplemental_entry: str


class UpdateArtifactVisibilityRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    visibility: ArtifactVisibility


class DeleteArtifactResponse(BaseModel):
    artifact_id: str
    deleted: bool = True
    no_change: bool


class ArtifactContentResponse(BaseModel):
    artifact_id: str
    owner_employee_id: str
    owner_display_name: str
    owner_department: str
    filename: str
    mime_type: str
    visibility: ArtifactVisibility
    sensitivity_level: str
    chunk_index: int
    total_chunks: int
    content_excerpt: str
    truncated: bool
