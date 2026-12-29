"""他人引用专区（方案 1 动态消解）接口 Schema。"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel

from app.model import ReferenceSource, ReferenceType

from .artifact import ArtifactResponse
from .relay import RelayResponse
from .work_note import WorkNoteResponse


class ExternalReferenceResponse(BaseModel):
    ref_type: ReferenceType
    ref_id: str
    source: ReferenceSource
    title: str
    owner_employee_id: str
    owner_display_name: str
    owner_department: str
    status: str
    last_referenced_at: datetime
    artifact: ArtifactResponse | None = None
    work_note: WorkNoteResponse | None = None
    relay: RelayResponse | None = None


class DeleteReferenceResponse(BaseModel):
    ref_type: ReferenceType
    ref_id: str
    removed: bool = True
    no_change: bool
