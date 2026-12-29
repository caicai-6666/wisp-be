"""原件上传（默认隐藏）、本人列表、全公司公开检索、透明度切换、物理删除与分段只读预览路由。"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Query, Request, UploadFile
from fastapi.responses import FileResponse

from app.model import ArtifactRecord, ArtifactSensitivity, ArtifactVisibility
from app.schema import (
    ArtifactContentResponse,
    ArtifactResponse,
    ArtifactUploadResponse,
    DeleteArtifactResponse,
    UpdateArtifactVisibilityRequest,
)
from app.service.artifact import ArtifactService, format_artifact_supplemental
from app.service.artifact_render import ArtifactRenderService
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.errors import ResourceNotFoundError
from app.service.reference import ExternalReferenceService

router = APIRouter(prefix="/artifacts", tags=["artifacts"])

_INLINE_SAFE_MIME_TYPES: frozenset[str] = frozenset(
    {
        "image/png",
        "image/jpeg",
        "image/webp",
        "image/gif",
        "application/pdf",
        "text/plain",
    }
)
_SAFE_MIME_RE = re.compile(r"^[a-z0-9][a-z0-9.+-]*/[a-z0-9][a-z0-9.+-]*$")
_SAFE_DOWNLOAD_EXT_RE = re.compile(r"^\.[A-Za-z0-9]{1,16}$")


def _build_safe_content_disposition(
    disposition: Literal["attachment", "inline"],
    filename: str,
) -> str:
    """构造防 Header 注入与兼容中文文件名的 RFC 5987 Content-Disposition。"""
    normalized = (filename or "").replace("\\", "/").rsplit("/", 1)[-1]
    clean = "".join(ch for ch in normalized if ord(ch) >= 0x20 and ord(ch) != 0x7F).strip()
    if not clean or clean in {".", ".."}:
        clean = "download.bin"

    ascii_chars = [
        ch if (0x20 <= ord(ch) <= 0x7E and ch not in {'"', "\\", "/", ";"}) else "_"
        for ch in clean
    ]
    ascii_fallback = re.sub(r"_+", "_", "".join(ascii_chars)).strip(" ._")
    if not ascii_fallback:
        ext = Path(clean).suffix
        safe_ext = ext if _SAFE_DOWNLOAD_EXT_RE.fullmatch(ext) else ".bin"
        ascii_fallback = f"download{safe_ext}"
    encoded = quote(clean, safe="")
    return f'{disposition}; filename="{ascii_fallback}"; filename*=UTF-8\'\'{encoded}'


def _to_response(record: ArtifactRecord) -> ArtifactResponse:
    return ArtifactResponse(
        artifact_id=record.artifact_id,
        owner_employee_id=record.employee_id,
        owner_display_name=record.owner_display_name,
        owner_department=record.owner_department,
        filename=record.filename,
        mime_type=record.mime_type,
        size_bytes=record.size_bytes,
        sha256=record.sha256,
        sensitivity_level=record.sensitivity_level,
        visibility=record.visibility,
        render_status=record.render_status,
        rendered_mime_type=record.rendered_mime_type,
        rendered_size_bytes=record.rendered_size_bytes,
        rendered_sha256=record.rendered_sha256,
        rendered_page_count=record.rendered_page_count,
        render_gap_id=record.render_gap_id,
        render_error_code=record.render_error_code,
        rendered_at=record.rendered_at,
        deleted_at=record.withdrawn_at,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


@router.post("/upload", response_model=ArtifactUploadResponse, status_code=201)
async def upload_artifact(
    request: Request,
    file: UploadFile = File(...),
    sensitivity_level: ArtifactSensitivity | None = Form(default=None),
    visibility: ArtifactVisibility = Form(default="private"),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ArtifactUploadResponse:
    """上传文件至存储目录并登记元数据（默认 visibility='private' 隐藏）；启用自动转换时经 artisan_conch 产出标准 PDF。"""
    service: ArtifactService = request.app.state.artifact_service
    render_service: ArtifactRenderService | None = getattr(
        request.app.state,
        "artifact_render_service",
        None,
    )
    content = await file.read()
    uploaded = await service.upload_artifact(
        current.employee_id,
        filename=file.filename or "upload.bin",
        content_bytes=content,
        mime_type=file.content_type,
        sensitivity_level=sensitivity_level,
        visibility=visibility,
    )
    final_record = uploaded.artifact
    if render_service is not None:
        try:
            final_record = await render_service.maybe_convert_on_upload(uploaded.artifact)
        except Exception:
            final_record = uploaded.artifact
    return ArtifactUploadResponse(
        artifact=_to_response(final_record),
        attachment_type=uploaded.attachment_reference.type if uploaded.attachment_reference else None,
        supplemental_entry=format_artifact_supplemental(
            final_record,
            reader_employee_id=current.employee_id,
        ),
    )


@router.get("", response_model=list[ArtifactResponse])
async def list_artifacts(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[ArtifactResponse]:
    """查询本人未删除原件元数据列表。"""
    service: ArtifactService = request.app.state.artifact_service
    records = await service.list_artifacts(
        current.employee_id,
        include_withdrawn=False,
        limit=limit,
    )
    return [_to_response(r) for r in records]


@router.get("/public", response_model=list[ArtifactResponse])
async def list_public_artifacts(
    request: Request,
    query: str | None = Query(default=None, max_length=200),
    owner_name: str | None = Query(default=None, max_length=64),
    owner_employee_id: str | None = Query(default=None, max_length=64),
    limit: int = Query(default=30, ge=1, le=100),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[ArtifactResponse]:
    """方案 B 全公司公开文件列表（强制注册在 /{artifact_id} 路由之前，仅返 visibility='shareable' 且未删除）。"""
    _ = current
    service: ArtifactService = request.app.state.artifact_service
    records = await service.list_public_artifacts(
        query=query,
        owner_name=owner_name,
        owner_employee_id=owner_employee_id,
        limit=limit,
    )
    return [_to_response(r) for r in records]


@router.get("/{artifact_id}", response_model=ArtifactResponse)
async def get_artifact(
    artifact_id: str,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ArtifactResponse:
    """实时鉴权读取单件原件元数据（注册在 /public 之后）；他人公开件记 viewed，404 时懒清理旧指针。"""
    service: ArtifactService = request.app.state.artifact_service
    ref_service: ExternalReferenceService = request.app.state.reference_service
    try:
        record = await service.get_accessible_artifact(current.employee_id, artifact_id=artifact_id)
    except ResourceNotFoundError:
        await ref_service.delete_reference_silent(
            current.employee_id,
            ref_type="artifact",
            ref_id=artifact_id,
        )
        raise
    if record.employee_id != current.employee_id:
        try:
            await ref_service.record_reference(
                current.employee_id,
                ref_type="artifact",
                ref_id=record.artifact_id,
                source="viewed",
            )
        except Exception:
            pass
    return _to_response(record)


@router.patch("/{artifact_id}/visibility", response_model=ArtifactResponse)
async def update_artifact_visibility(
    artifact_id: str,
    payload: UpdateArtifactVisibilityRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ArtifactResponse:
    """本人一键切换原件透明度（private <-> shareable）。"""
    service: ArtifactService = request.app.state.artifact_service
    updated = await service.update_visibility(
        current.employee_id,
        artifact_id=artifact_id,
        visibility=payload.visibility,
    )
    return _to_response(updated)


@router.delete("/{artifact_id}", response_model=DeleteArtifactResponse)
async def delete_artifact(
    artifact_id: str,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> DeleteArtifactResponse:
    """本人删除原件：写库墓碑并物理删除磁盘文件（幂等）。"""
    service: ArtifactService = request.app.state.artifact_service
    record, no_change = await service.delete_artifact(
        current.employee_id,
        artifact_id=artifact_id,
    )
    return DeleteArtifactResponse(
        artifact_id=record.artifact_id,
        deleted=True,
        no_change=no_change,
    )


@router.get("/{artifact_id}/content", response_model=ArtifactContentResponse)
async def read_artifact_content(
    artifact_id: str,
    request: Request,
    chunk_index: int = Query(default=1, ge=1),
    max_chars: int = Query(default=2000, ge=200, le=4000),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ArtifactContentResponse:
    """分段只读预览：本人未删除 OR 任意同事公开未删除；同事隐藏或已删除返回 404 并懒清理旧指针。"""
    service: ArtifactService = request.app.state.artifact_service
    ref_service: ExternalReferenceService = request.app.state.reference_service
    try:
        chunk = await service.inspect_artifact(
            current.employee_id,
            artifact_id=artifact_id,
            chunk_index=chunk_index,
            max_chars=max_chars,
        )
    except ResourceNotFoundError as exc:
        if exc.code == "artifact_not_found":
            await ref_service.delete_reference_silent(
                current.employee_id,
                ref_type="artifact",
                ref_id=artifact_id,
            )
        raise
    if chunk.owner_employee_id != current.employee_id:
        try:
            await ref_service.record_reference(
                current.employee_id,
                ref_type="artifact",
                ref_id=chunk.artifact_id,
                source="viewed",
            )
        except Exception:
            pass
    return ArtifactContentResponse(
        artifact_id=chunk.artifact_id,
        owner_employee_id=chunk.owner_employee_id,
        owner_display_name=chunk.owner_display_name,
        owner_department=chunk.owner_department,
        filename=chunk.filename,
        mime_type=chunk.mime_type,
        visibility=chunk.visibility,
        sensitivity_level=chunk.sensitivity_level,
        chunk_index=chunk.chunk_index,
        total_chunks=chunk.total_chunks,
        content_excerpt=chunk.content_excerpt,
        truncated=chunk.truncated,
    )


@router.get("/{artifact_id}/download")
async def download_artifact(
    artifact_id: str,
    request: Request,
    disposition: Literal["attachment", "inline"] = Query(default="attachment"),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> FileResponse:
    """下载或受控预览原件二进制：仅白名单安全 MIME 允许 inline，其余强制 attachment + nosniff + no-store。"""
    service: ArtifactService = request.app.state.artifact_service
    ref_service: ExternalReferenceService = request.app.state.reference_service
    try:
        record, file_path = await service.get_accessible_artifact_file(
            current.employee_id,
            artifact_id=artifact_id,
        )
    except ResourceNotFoundError as exc:
        if exc.code == "artifact_not_found":
            await ref_service.delete_reference_silent(
                current.employee_id,
                ref_type="artifact",
                ref_id=artifact_id,
            )
        raise
    if record.employee_id != current.employee_id:
        try:
            await ref_service.record_reference(
                current.employee_id,
                ref_type="artifact",
                ref_id=record.artifact_id,
                source="viewed",
            )
        except Exception:
            pass
    raw_mime = (record.mime_type or "").split(";", 1)[0].strip().lower()
    safe_mime = raw_mime if _SAFE_MIME_RE.fullmatch(raw_mime) else "application/octet-stream"
    effective_disp: Literal["attachment", "inline"] = (
        "inline" if (disposition == "inline" and safe_mime in _INLINE_SAFE_MIME_TYPES) else "attachment"
    )
    return FileResponse(
        path=file_path,
        media_type=safe_mime,
        headers={
            "Content-Disposition": _build_safe_content_disposition(effective_disp, record.filename),
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "private, no-store",
        },
    )
