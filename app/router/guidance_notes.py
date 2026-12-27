"""分身小纸条状态查看与忽略路由。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from app.model import GuidanceNoteRecord
from app.schema import DismissGuidanceNoteRequest, GuidanceNoteResponse
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.guidance_note import GuidanceNoteService

router = APIRouter(prefix="/guidance-notes", tags=["guidance-notes"])


def _to_response(record: GuidanceNoteRecord) -> GuidanceNoteResponse:
    return GuidanceNoteResponse(
        guidance_id=record.guidance_id,
        topic=record.topic,
        guidance_text=record.guidance_text,
        source_summary=record.source_summary,
        status=record.status,
        expires_at=record.expires_at,
        consumed_at=record.consumed_at,
        version=record.version,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


@router.get("", response_model=list[GuidanceNoteResponse])
async def list_guidance_notes(
    request: Request,
    limit: int | None = Query(default=None, ge=1, le=50),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[GuidanceNoteResponse]:
    """查看本人当前 active 且未过期的小纸条队列。"""
    service: GuidanceNoteService = request.app.state.guidance_service
    records = await service.list_active(current.employee_id, limit=limit)
    return [_to_response(r) for r in records]


@router.post("/{guidance_id}/dismiss", response_model=GuidanceNoteResponse)
async def dismiss_guidance_note(
    guidance_id: str,
    payload: DismissGuidanceNoteRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> GuidanceNoteResponse:
    """将本人小纸条标记为 dismissed（乐观锁）。"""
    service: GuidanceNoteService = request.app.state.guidance_service
    updated = await service.mark_dismissed(
        current.employee_id,
        guidance_id=guidance_id,
        expected_version=payload.expected_version,
    )
    return _to_response(updated)
