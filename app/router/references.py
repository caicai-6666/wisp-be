"""他人引用专区（方案 1 动态消解）与手动移除路由。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from app.model import ReferenceType
from app.schema import DeleteReferenceResponse, ExternalReferenceResponse
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.reference import ExternalReferenceService, ResolvedReferenceItem
from app.service.relay import RelayListItem

from .artifacts import _to_response as _artifact_to_response
from .relays import _to_response as _relay_to_response
from .work_notes import _to_response as _note_to_response

router = APIRouter(prefix="/references", tags=["references"])


def _to_response(item: ResolvedReferenceItem, *, owner_employee_id: str) -> ExternalReferenceResponse:
    return ExternalReferenceResponse(
        ref_type=item.ref_type,
        ref_id=item.ref_id,
        source=item.source,
        title=item.title,
        owner_employee_id=item.owner_employee_id,
        owner_display_name=item.owner_display_name,
        owner_department=item.owner_department,
        status=item.status,
        last_referenced_at=item.last_referenced_at,
        artifact=_artifact_to_response(item.artifact) if item.artifact is not None else None,
        work_note=_note_to_response(item.work_note) if item.work_note is not None else None,
        relay=(
            _relay_to_response(
                RelayListItem(relay=item.relay, counterpart_name=item.counterpart_name),
                owner_employee_id=owner_employee_id,
            )
            if item.relay is not None
            else None
        ),
    )


@router.get("", response_model=list[ExternalReferenceResponse])
async def list_references(
    request: Request,
    ref_type: ReferenceType | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[ExternalReferenceResponse]:
    """方案 1 动态消解他人引用专区（实时关联源表过滤并清理失效指针，零元数据泄露）。"""
    ref_service: ExternalReferenceService = request.app.state.reference_service
    items = await ref_service.list_resolved_references(
        current.employee_id,
        ref_type=ref_type,
        limit=limit,
    )
    return [_to_response(it, owner_employee_id=current.employee_id) for it in items]


@router.delete("/{ref_type}/{ref_id}", response_model=DeleteReferenceResponse)
async def delete_reference(
    ref_type: ReferenceType,
    ref_id: str,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> DeleteReferenceResponse:
    """手动从本人他人引用专区移除条目（幂等；非法 ref_type 返回 422）。"""
    ref_service: ExternalReferenceService = request.app.state.reference_service
    removed = await ref_service.delete_reference(
        current.employee_id,
        ref_type=ref_type,
        ref_id=ref_id,
    )
    return DeleteReferenceResponse(
        ref_type=ref_type,
        ref_id=ref_id,
        removed=True,
        no_change=not removed,
    )
