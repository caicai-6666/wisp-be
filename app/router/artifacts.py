"""原件上传（隔离暂存）、列表、本人撤回与可信审批放行路由。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, File, Form, Query, Request, UploadFile

from app.model import ArtifactRecord, ArtifactSensitivity
from app.schema import (
    ApproveArtifactRequest,
    ArtifactResponse,
    ArtifactUploadResponse,
    WithdrawArtifactResponse,
)
from app.service.artifact import ArtifactService
from app.service.auth import AuthenticatedEmployee, get_current_employee

router = APIRouter(prefix="/artifacts", tags=["artifacts"])


def _to_response(record: ArtifactRecord) -> ArtifactResponse:
    return ArtifactResponse(
        artifact_id=record.artifact_id,
        filename=record.filename,
        mime_type=record.mime_type,
        size_bytes=record.size_bytes,
        sha256=record.sha256,
        sensitivity_level=record.sensitivity_level,
        approval_status=record.approval_status,
        withdrawn_at=record.withdrawn_at,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


@router.post("/upload", response_model=ArtifactUploadResponse, status_code=201)
async def upload_artifact(
    request: Request,
    file: UploadFile = File(...),
    sensitivity_level: ArtifactSensitivity | None = Form(default=None),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ArtifactUploadResponse:
    """上传文件至隔离暂存目录并登记为 approval_status='pending'。"""
    service: ArtifactService = request.app.state.artifact_service
    content = await file.read()
    uploaded = await service.upload_artifact(
        current.employee_id,
        filename=file.filename or "upload.bin",
        content_bytes=content,
        mime_type=file.content_type,
        sensitivity_level=sensitivity_level,
    )
    return ArtifactUploadResponse(
        artifact=_to_response(uploaded.artifact),
        attachment_type=uploaded.attachment_reference.type if uploaded.attachment_reference else None,
        supplemental_entry=uploaded.supplemental_entry,
    )


@router.get("", response_model=list[ArtifactResponse])
async def list_artifacts(
    request: Request,
    include_withdrawn: bool = Query(default=False),
    limit: int = Query(default=50, ge=1, le=200),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[ArtifactResponse]:
    """查询本人已上传原件元数据列表。"""
    service: ArtifactService = request.app.state.artifact_service
    records = await service.list_artifacts(
        current.employee_id,
        include_withdrawn=include_withdrawn,
        limit=limit,
    )
    return [_to_response(r) for r in records]


@router.post("/{artifact_id}/withdraw", response_model=WithdrawArtifactResponse)
async def withdraw_artifact(
    artifact_id: str,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> WithdrawArtifactResponse:
    """本人逻辑撤回原件（幂等）。"""
    service: ArtifactService = request.app.state.artifact_service
    record, no_change = await service.withdraw_artifact(
        current.employee_id,
        artifact_id=artifact_id,
    )
    return WithdrawArtifactResponse(artifact=_to_response(record), no_change=no_change)


@router.post("/{artifact_id}/approval", response_model=ArtifactResponse)
async def approve_or_reject_artifact(
    artifact_id: str,
    payload: ApproveArtifactRequest,
    request: Request,
    approver: AuthenticatedEmployee = Depends(get_current_employee),
) -> ArtifactResponse:
    """原件审批端点：强制校验服务端可信审批人白名单（WISP_APPROVER_AUTH_SUBJECTS）。"""
    service: ArtifactService = request.app.state.artifact_service
    updated = await service.approve_or_reject_artifact(
        approver,
        owner_employee_id=payload.owner_employee_id,
        artifact_id=artifact_id,
        target_status=payload.target_status,
    )
    return _to_response(updated)
