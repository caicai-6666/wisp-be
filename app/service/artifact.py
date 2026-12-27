"""原件上传隔离落盘、轻量引用构建、分段查看与可信审批放行服务。"""

from __future__ import annotations

import hashlib
import math
import mimetypes
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from agent_core import AttachmentReference

from app.config.wisp import WispPolicySettings
from app.model import ArtifactRecord, ArtifactSensitivity, VALID_SENSITIVITY_LEVELS, new_uuid_v4
from app.repository.artifact import ArtifactRepository

from .auth import AuthenticatedEmployee
from .errors import (
    AuthorizationError,
    InvalidInputError,
    ResourceNotFoundError,
    map_repository_error,
)

_SAFE_EXT_RE = re.compile(r"^\.[a-zA-Z0-9]{1,12}$")
_TEXT_MIME_PREFIXES = ("text/",)
_TEXT_MIME_EXACT = frozenset(
    {
        "application/json",
        "application/xml",
        "application/x-yaml",
        "application/yaml",
        "application/csv",
        "application/markdown",
    }
)


def _media_type_for_mime(mime_type: str) -> Literal["images", "audio", "video"] | None:
    lowered = mime_type.lower()
    if lowered.startswith("image/"):
        return "images"
    if lowered.startswith("audio/"):
        return "audio"
    if lowered.startswith("video/"):
        return "video"
    return None


def _is_text_readable(mime_type: str, filename: str) -> bool:
    lowered = mime_type.lower()
    if lowered.startswith(_TEXT_MIME_PREFIXES) or lowered in _TEXT_MIME_EXACT:
        return True
    ext = Path(filename).suffix.lower()
    return ext in {".txt", ".md", ".csv", ".json", ".yaml", ".yml", ".log", ".xml"}


def format_artifact_supplemental(record: ArtifactRecord) -> str:
    """将已登记原件格式化为轻量 supplemental 清单（严禁注入正文或 Base64）。"""
    safe_name = record.filename.replace("\r", " ").replace("\n", " ").replace("`", "'")
    sealed_note = (
        "（隔离暂存待审：严禁外泄至跨同事协同或后续入图）"
        if record.approval_status == "pending"
        else f"（审批状态：{record.approval_status}）"
    )
    return (
        f"- 附件：{safe_name} | ID: {record.artifact_id} | 类型: {record.mime_type} "
        f"| 大小: {record.size_bytes} 字节 | 敏感级: {record.sensitivity_level} "
        f"| 状态: {record.approval_status} {sealed_note}"
    )


@dataclass(frozen=True)
class UploadedArtifactResult:
    artifact: ArtifactRecord
    attachment_reference: AttachmentReference | None
    supplemental_entry: str


@dataclass(frozen=True)
class InspectedArtifactChunk:
    artifact_id: str
    filename: str
    mime_type: str
    approval_status: str
    sensitivity_level: str
    chunk_index: int
    total_chunks: int
    content_excerpt: str
    truncated: bool


class ArtifactService:
    """管理 DATA_DIR/artifacts/ 隔离存储与 wisp_artifacts 治理台账。"""

    def __init__(
        self,
        repo: ArtifactRepository,
        *,
        data_dir: Path,
        policy: WispPolicySettings,
    ) -> None:
        self._repo = repo
        self._artifacts_root = (data_dir / "artifacts").resolve()
        self._policy = policy

    @property
    def artifacts_root(self) -> Path:
        return self._artifacts_root

    def _safe_target_path(self, *, owner_employee_id: str, artifact_id: str, filename: str) -> Path:
        ext = Path(filename).suffix.lower()
        safe_ext = ext if _SAFE_EXT_RE.fullmatch(ext) else ".bin"
        owner_dir = (self._artifacts_root / owner_employee_id).resolve()
        if not owner_dir.is_relative_to(self._artifacts_root):
            raise InvalidInputError("invalid_owner_path", "非法员工存储路径。")
        candidate = (owner_dir / f"{artifact_id}{safe_ext}").resolve()
        if not candidate.is_relative_to(owner_dir):
            raise InvalidInputError("invalid_storage_path", "非法原件存储路径。")
        return candidate

    def _resolve_existing_path(self, storage_uri: str) -> Path:
        if not storage_uri.startswith("file://"):
            raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径不可用。")
        raw_path = Path(storage_uri.removeprefix("file://")).resolve()
        if not raw_path.is_relative_to(self._artifacts_root) or not raw_path.is_file():
            raise ResourceNotFoundError("artifact_file_missing", "原件文件不存在或不可读取。")
        return raw_path

    async def upload_artifact(
        self,
        owner_employee_id: str,
        *,
        filename: str,
        content_bytes: bytes,
        mime_type: str | None = None,
        sensitivity_level: ArtifactSensitivity | None = None,
    ) -> UploadedArtifactResult:
        safe_filename = Path(filename or "").name.strip()
        if not safe_filename or safe_filename in {".", ".."}:
            raise InvalidInputError("invalid_filename", "上传文件名不能为空。")
        if not content_bytes:
            raise InvalidInputError("empty_file", "上传文件内容不能为空。")
        if len(content_bytes) > self._policy.artifact_max_upload_bytes:
            raise InvalidInputError(
                "file_too_large",
                f"上传文件超出大小上限（{self._policy.artifact_max_upload_bytes} 字节）。",
            )

        resolved_mime = (mime_type or "").split(";", 1)[0].strip().lower()
        if not resolved_mime:
            guessed, _ = mimetypes.guess_type(safe_filename)
            resolved_mime = guessed or "application/octet-stream"

        raw_sensitivity = (sensitivity_level or self._policy.default_artifact_sensitivity).strip().lower()
        if raw_sensitivity not in VALID_SENSITIVITY_LEVELS:
            raise InvalidInputError("invalid_sensitivity", "非法敏感等级标识。")

        artifact_id = new_uuid_v4()
        sha256_hex = hashlib.sha256(content_bytes).hexdigest()
        target_path = self._safe_target_path(
            owner_employee_id=owner_employee_id,
            artifact_id=artifact_id,
            filename=safe_filename,
        )
        # 仅在实际上传时按需创建隔离目录，避免启动或测试污染 data/。
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_bytes(content_bytes)
        storage_uri = f"file://{target_path}"

        try:
            record = await self._repo.register(
                owner_employee_id=owner_employee_id,
                storage_uri=storage_uri,
                filename=safe_filename,
                mime_type=resolved_mime,
                size_bytes=len(content_bytes),
                sha256=sha256_hex,
                sensitivity_level=raw_sensitivity,  # type: ignore[arg-type]
                artifact_id=artifact_id,
            )
        except Exception as exc:
            target_path.unlink(missing_ok=True)
            raise map_repository_error(exc) from exc

        media_type = _media_type_for_mime(record.mime_type)
        attachment_ref = (
            AttachmentReference(type=media_type, file_id=record.artifact_id)
            if media_type is not None
            else None
        )
        return UploadedArtifactResult(
            artifact=record,
            attachment_reference=attachment_ref,
            supplemental_entry=format_artifact_supplemental(record),
        )

    async def inspect_artifact(
        self,
        owner_employee_id: str,
        *,
        artifact_id: str,
        chunk_index: int = 1,
        max_chars: int = 2000,
    ) -> InspectedArtifactChunk:
        if chunk_index < 1:
            raise InvalidInputError("invalid_chunk_index", "分段序号 chunk_index 必须从 1 开始。")
        effective_max_chars = max(200, min(int(max_chars), self._policy.artifact_inspect_max_chars))
        try:
            record = await self._repo.get_for_owner(
                owner_employee_id=owner_employee_id,
                artifact_id=artifact_id,
                include_withdrawn=False,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if record is None:
            raise ResourceNotFoundError("artifact_not_found", "原件不存在、已撤回或无权限访问。")

        file_path = self._resolve_existing_path(record.storage_uri)
        if _is_text_readable(record.mime_type, record.filename):
            raw_text = file_path.read_bytes().decode("utf-8", errors="replace")
            total_chunks = max(1, math.ceil(len(raw_text) / effective_max_chars))
            if chunk_index > total_chunks:
                raise InvalidInputError(
                    "chunk_out_of_range",
                    f"分段序号超出范围，当前原件共 {total_chunks} 段。",
                )
            start = (chunk_index - 1) * effective_max_chars
            end = start + effective_max_chars
            excerpt = raw_text[start:end]
            truncated = end < len(raw_text)
        else:
            if chunk_index != 1:
                raise InvalidInputError("chunk_out_of_range", "非文本原件仅支持第 1 段元数据摘要查看。")
            total_chunks = 1
            excerpt = (
                f"[二进制/媒体原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                f"大小：{record.size_bytes} 字节（当前未启用离线正文抽取）。"
            )
            truncated = False

        return InspectedArtifactChunk(
            artifact_id=record.artifact_id,
            filename=record.filename,
            mime_type=record.mime_type,
            approval_status=record.approval_status,
            sensitivity_level=record.sensitivity_level,
            chunk_index=chunk_index,
            total_chunks=total_chunks,
            content_excerpt=excerpt,
            truncated=truncated,
        )

    async def list_artifacts(
        self,
        owner_employee_id: str,
        *,
        include_withdrawn: bool = False,
        limit: int = 50,
    ) -> list[ArtifactRecord]:
        try:
            return await self._repo.list_for_owner(
                owner_employee_id=owner_employee_id,
                include_withdrawn=include_withdrawn,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_sealed_artifact_fingerprints(
        self,
        owner_employee_id: str,
    ) -> list[tuple[str, tuple[str, ...]]]:
        """返回本人未撤回且未审批放行（pending/rejected）原件的 ID 与文本特征片段，供出站防泄漏守卫校验。"""
        records = await self.list_artifacts(owner_employee_id, include_withdrawn=False, limit=200)
        fingerprints: list[tuple[str, tuple[str, ...]]] = []
        for rec in records:
            if rec.approval_status == "approved":
                continue
            snippets: list[str] = []
            if _is_text_readable(rec.mime_type, rec.filename):
                try:
                    file_path = self._resolve_existing_path(rec.storage_uri)
                    raw_text = file_path.read_bytes()[:65536].decode("utf-8", errors="ignore")
                    for line in raw_text.splitlines():
                        cleaned = line.strip()
                        if len(cleaned.replace(" ", "")) >= 10:
                            snippets.append(cleaned)
                    trimmed = raw_text.strip()
                    if not snippets and 4 <= len(trimmed.replace(" ", "")) <= 200:
                        snippets.append(trimmed)
                except Exception:
                    pass
            fingerprints.append((rec.artifact_id, tuple(snippets[:100])))
        return fingerprints

    async def withdraw_artifact(
        self,
        owner_employee_id: str,
        *,
        artifact_id: str,
    ) -> tuple[ArtifactRecord, bool]:
        try:
            return await self._repo.withdraw(
                owner_employee_id=owner_employee_id,
                artifact_id=artifact_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def approve_or_reject_artifact(
        self,
        approver: AuthenticatedEmployee,
        *,
        owner_employee_id: str,
        artifact_id: str,
        target_status: Literal["approved", "rejected"],
    ) -> ArtifactRecord:
        """强制校验服务端可信审批人白名单（WISP_APPROVER_AUTH_SUBJECTS），严禁信任客户端角色头。"""
        if not approver.is_approver:
            raise AuthorizationError("approver_required", "当前账号不具备原件审批权限。")
        try:
            return await self._repo.update_approval_status(
                owner_employee_id=owner_employee_id,
                artifact_id=artifact_id,
                target_status=target_status,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def build_message_attachments_for_ids(
        self,
        owner_employee_id: str,
        artifact_ids: Sequence[str],
    ) -> tuple[tuple[AttachmentReference, ...], str]:
        """校验本人未撤回附件并生成媒体 AttachmentReference 与轻量 supplemental 块。"""
        if not artifact_ids:
            return (), ""
        refs: list[AttachmentReference] = []
        lines = ["本轮上传/关联的附件清单（需查阅文本内容请调用 inspect_artifact）："]
        seen: set[str] = set()
        for aid in artifact_ids:
            if aid in seen:
                continue
            seen.add(aid)
            try:
                record = await self._repo.get_for_owner(
                    owner_employee_id=owner_employee_id,
                    artifact_id=aid,
                    include_withdrawn=False,
                )
            except Exception as exc:
                raise map_repository_error(exc) from exc
            if record is None:
                raise ResourceNotFoundError("artifact_not_found", "关联附件不存在、已撤回或无权限访问。")
            media_type = _media_type_for_mime(record.mime_type)
            if media_type is not None:
                refs.append(AttachmentReference(type=media_type, file_id=record.artifact_id))
            lines.append(format_artifact_supplemental(record))
        return tuple(refs), "\n".join(lines)
