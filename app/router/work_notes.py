"""工作笔记列表、shareable 轻开关、纠偏与逻辑撤回路由。"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from app.model import WorkNoteRecord
from app.schema import (
    CorrectNoteRequest,
    CorrectNoteResponse,
    UpdateNoteVisibilityRequest,
    WithdrawNoteRequest,
    WithdrawNoteResponse,
    WorkNoteResponse,
)
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.errors import ResourceNotFoundError
from app.service.reference import ExternalReferenceService
from app.service.work_note import WorkNoteService

router = APIRouter(prefix="/work-notes", tags=["work-notes"])


def _to_response(record: WorkNoteRecord) -> WorkNoteResponse:
    return WorkNoteResponse(
        note_id=record.note_id,
        owner_employee_id=record.employee_id,
        owner_display_name=record.owner_display_name,
        owner_department=record.owner_department,
        category=record.category,
        relative_path=record.relative_path,
        title=record.title,
        description=record.description,
        sha256=record.sha256,
        size_bytes=record.size_bytes,
        line_count=record.line_count,
        content=record.content,
        tags=list(record.tags),
        visibility=record.visibility,
        supersedes_note_id=record.supersedes_note_id,
        withdrawn_at=record.withdrawn_at,
        version=record.version,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


@router.get("", response_model=list[WorkNoteResponse])
async def list_work_notes(
    request: Request,
    visibility: Literal["private", "shareable"] | None = Query(default=None),
    category: str | None = Query(default=None, max_length=64),
    q: str | None = Query(default=None, max_length=200),
    limit: int = Query(default=50, ge=1, le=200),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[WorkNoteResponse]:
    """查询本人未撤回的工作笔记列表。"""
    service: WorkNoteService = request.app.state.work_note_service
    records = await service.list_notes(
        current.employee_id,
        visibility=visibility,
        category=category,
        query=q,
        limit=limit,
    )
    return [_to_response(r) for r in records]


@router.get("/public", response_model=list[WorkNoteResponse])
async def list_public_work_notes(
    request: Request,
    query: str | None = Query(default=None, max_length=200),
    owner_name: str | None = Query(default=None, max_length=64),
    owner_employee_id: str | None = Query(default=None, max_length=64),
    category: str | None = Query(default=None, max_length=64),
    limit: int = Query(default=30, ge=1, le=100),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[WorkNoteResponse]:
    """全公司公开工作笔记检索（强制注册在 /{note_id} 路由之前，仅返 visibility='shareable' 且未撤回）。"""
    _ = current
    service: WorkNoteService = request.app.state.work_note_service
    records = await service.list_public_notes(
        query=query,
        owner_name=owner_name,
        owner_employee_id=owner_employee_id,
        category=category,
        limit=limit,
    )
    return [_to_response(r) for r in records]


@router.get("/{note_id}", response_model=WorkNoteResponse)
async def get_work_note(
    note_id: str,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> WorkNoteResponse:
    """实时鉴权读取单条工作笔记（本人未撤回 OR 同事 shareable 未撤回）；404 时懒清理旧外部引用指针。"""
    service: WorkNoteService = request.app.state.work_note_service
    ref_service: ExternalReferenceService = request.app.state.reference_service
    try:
        record = await service.get_accessible_note(current.employee_id, note_id=note_id)
    except ResourceNotFoundError:
        await ref_service.delete_reference_silent(
            current.employee_id,
            ref_type="work_note",
            ref_id=note_id,
        )
        raise
    if record.employee_id != current.employee_id:
        try:
            await ref_service.record_reference(
                current.employee_id,
                ref_type="work_note",
                ref_id=record.note_id,
                source="viewed",
            )
        except Exception:
            pass
    return _to_response(record)


@router.patch("/{note_id}/visibility", response_model=WorkNoteResponse)
async def update_note_visibility(
    note_id: str,
    payload: UpdateNoteVisibilityRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> WorkNoteResponse:
    """切换本人笔记 private / shareable 可见性开关。"""
    service: WorkNoteService = request.app.state.work_note_service
    updated = await service.update_visibility(
        current.employee_id,
        note_id=note_id,
        visibility=payload.visibility,
        expected_version=payload.expected_version,
    )
    return _to_response(updated)


@router.post("/{note_id}/correct", response_model=CorrectNoteResponse)
async def correct_work_note(
    note_id: str,
    payload: CorrectNoteRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> CorrectNoteResponse:
    """单事务纠偏本人笔记（幂等键冲突脱敏返回 409）。"""
    service: WorkNoteService = request.app.state.work_note_service
    result = await service.correct_note(
        current.employee_id,
        target_note_id=note_id,
        expected_version=payload.expected_version,
        corrected_content=payload.corrected_content,
        idempotency_key=payload.idempotency_key,
        visibility=payload.visibility,
        category=payload.category,
        tags=payload.tags,
    )
    return CorrectNoteResponse(
        previous_note=_to_response(result.previous_note),
        new_note=_to_response(result.new_note),
    )


@router.post("/{note_id}/withdraw", response_model=WithdrawNoteResponse)
async def withdraw_work_note(
    note_id: str,
    payload: WithdrawNoteRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> WithdrawNoteResponse:
    """逻辑撤回本人笔记（重复撤回幂等返回 no_change=true）。"""
    service: WorkNoteService = request.app.state.work_note_service
    result = await service.withdraw_note(
        current.employee_id,
        note_id=note_id,
        expected_version=payload.expected_version,
    )
    return WithdrawNoteResponse(
        note_id=result.record_id,
        withdrawn_at=result.withdrawn_at,
        version=result.version,
        no_change=result.no_change,
    )


@router.delete("/{note_id}", response_model=WithdrawNoteResponse)
async def delete_work_note(
    note_id: str,
    request: Request,
    expected_version: int | None = Query(default=None, ge=1),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> WithdrawNoteResponse:
    """删除本人工作笔记（逻辑撤回墓碑并清理磁盘文件与空子目录，重复调用幂等）。"""
    service: WorkNoteService = request.app.state.work_note_service
    result = await service.delete_note(
        current.employee_id,
        note_id=note_id,
        expected_version=expected_version,
    )
    return WithdrawNoteResponse(
        note_id=result.record_id,
        withdrawn_at=result.withdrawn_at,
        version=result.version,
        no_change=result.no_change,
    )
