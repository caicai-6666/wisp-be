"""原件上传落盘、透明度控制（隐藏/公开）、全公司公开检索、物理删除与防泄守卫服务。"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import logging
import math
import mimetypes
import os
import re
import secrets
import stat
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from agent_core import AttachmentReference
from agent_core.infrastructure.pdf_lock import serialized_pdf_operation

from app.config.wisp import WispPolicySettings
from app.model import (
    ArtifactRecord,
    ArtifactSensitivity,
    ArtifactVisibility,
    SealedTextGuard,
    StreamingFileTextGuard,
    VALID_ARTIFACT_VISIBILITIES,
    VALID_SENSITIVITY_LEVELS,
    ensure_uuid_v4,
    new_uuid_v4,
)
from app.repository.artifact import ArtifactRepository

from .errors import (
    BusinessConflictError,
    BusinessPolicyError,
    InvalidInputError,
    ResourceNotFoundError,
    map_repository_error,
)

if TYPE_CHECKING:
    from .client_events import ClientEventHub

logger = logging.getLogger(__name__)

_SAFE_EXT_RE = re.compile(r"^\.[a-zA-Z0-9]{1,12}$")
_INVALID_EMP_ID_CHARS = frozenset({"\x00", "/", "\\", ":"})
_MAX_TRACKED_DELETED_IDS = 10_000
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


def _has_control_chars(text: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in text)


def _validate_employee_id(employee_id: str) -> str:
    if not isinstance(employee_id, str):
        raise InvalidInputError("invalid_owner_path", "员工标识必须是字符串。")
    if _has_control_chars(employee_id):
        raise InvalidInputError("invalid_owner_path", "非法员工存储目录标识。")
    emp_id = employee_id.strip()
    if (
        not emp_id
        or len(emp_id) > 64
        or emp_id in {".", ".."}
        or any(ch in _INVALID_EMP_ID_CHARS for ch in emp_id)
    ):
        raise InvalidInputError("invalid_owner_path", "非法员工存储目录标识。")
    return emp_id


def _is_pdf_artifact(mime_type: str, filename: str) -> bool:
    base_mime = (mime_type or "").split(";", 1)[0].strip().lower()
    if base_mime == "application/pdf":
        return True
    return Path(filename or "").suffix.lower() == ".pdf"


def _read_regular_file_no_follow(
    path: Path,
    *,
    missing_code: str,
    missing_message: str,
) -> bytes:
    """使用 O_NOFOLLOW 安全读取普通文件字节，拒绝符号链接及非普通文件。"""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError:
        raise ResourceNotFoundError(missing_code, missing_message) from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ResourceNotFoundError(missing_code, missing_message)
        chunks: list[bytes] = []
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _write_all_and_fsync(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(data):
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("short write")
        written += n
    os.fsync(fd)


def _fsync_dir_best_effort(dir_path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        dir_fd = os.open(str(dir_path), flags)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


@serialized_pdf_operation
def _extract_pdf_text_bytes(pdf_bytes: bytes) -> str:
    """使用 PyMuPDF（进程锁串行化）从内存 PDF 字节抽取全部页面文本。"""
    if not pdf_bytes or not pdf_bytes.startswith(b"%PDF-"):
        raise ValueError("PDF 文件头无效或为空。")
    try:
        import pymupdf as _pymupdf
    except ImportError:
        import fitz as _pymupdf  # type: ignore[no-redef]
    doc = _pymupdf.open(stream=pdf_bytes, filetype="pdf")
    try:
        if not doc.is_pdf:
            raise ValueError("文件实际格式不是有效的 PDF 文档。")
        if doc.needs_pass:
            raise ValueError("加密 PDF 无法核验正文。")
        page_texts: list[str] = []
        for page in doc:
            text = page.get_text("text")
            if text and text.strip():
                page_texts.append(text)
        return "\n".join(page_texts)
    finally:
        doc.close()


def _cleanup_empty_dirs_strict(start_dir: Path, *, stop_at: Path) -> None:
    """仅向上清理严格位于 stop_at 内部的空子目录，绝不删除 stop_at 自身或外部目录。"""
    cur = start_dir
    while cur != stop_at and cur.is_relative_to(stop_at):
        if cur.is_symlink():
            break
        try:
            cur.rmdir()
        except OSError:
            break
        cur = cur.parent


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


def _format_render_status_tag(record: ArtifactRecord) -> str:
    status = record.render_status
    if status == "ready":
        if record.rendered_page_count is not None and record.rendered_page_count > 0:
            return f"已转标准 PDF（共 {record.rendered_page_count} 页，可用 view_artifact_pdf 逐页查看）"
        return "已转标准 PDF（可用 view_artifact_pdf 逐页查看）"
    if status == "pending":
        return "转换中（稍后可用 view_artifact_pdf 查看）"
    if status == "unsupported":
        if _is_pdf_artifact(record.mime_type, record.filename):
            return "当前格式暂不支持视觉转换（已记入能力缺口，原件为 PDF 可直接用 view_artifact_pdf 逐页查看）"
        if _is_text_readable(record.mime_type, record.filename):
            return "当前格式暂不支持视觉转换（已记入能力缺口，纯文本可用 inspect_artifact 查看）"
        return "当前格式暂不支持视觉转换（已记入能力缺口）"
    if status == "failed":
        if _is_pdf_artifact(record.mime_type, record.filename):
            return "标准格式转换失败（已降级，原件为 PDF 可直接用 view_artifact_pdf 逐页查看）"
        if _is_text_readable(record.mime_type, record.filename):
            return "标准格式转换失败（已降级，纯文本可用 inspect_artifact 查看）"
        return "标准格式转换失败（已降级，原件已保留）"
    if _is_pdf_artifact(record.mime_type, record.filename):
        return "原件为 PDF（可用 view_artifact_pdf 逐页查看）"
    if _is_text_readable(record.mime_type, record.filename):
        return "纯文本可用 inspect_artifact 查看"
    return "未触发视觉转换（原件已保留）"


def format_artifact_supplemental(
    record: ArtifactRecord,
    *,
    reader_employee_id: str | None = None,
) -> str:
    """将已登记原件格式化为轻量 supplemental 清单（严禁注入正文或 Base64）。"""
    safe_name = record.filename.replace("\r", " ").replace("\n", " ").replace("`", "'")
    safe_owner = (record.owner_display_name or record.employee_id).replace("\r", " ").replace("\n", " ").replace("`", "'")
    safe_dept = (record.owner_department or "").replace("\r", " ").replace("\n", " ").replace("`", "'")
    owner_meta = f"{safe_owner} / {safe_dept}" if safe_dept else safe_owner
    if reader_employee_id is not None and record.employee_id != reader_employee_id:
        owner_tag = f"同事公开文件（{owner_meta}）"
    else:
        owner_tag = f"本人文件（{owner_meta}）"
    vis_note = (
        "（隐藏：仅本人可见，严禁外泄至跨同事协同）"
        if record.visibility == "private"
        else "（公开：允许同事检索、阅读与引用）"
    )
    render_tag = _format_render_status_tag(record)
    return (
        f"- 附件：{safe_name} | ID: {record.artifact_id} | 归属: {owner_tag} | 类型: {record.mime_type} "
        f"| 大小: {record.size_bytes} 字节 | 敏感级: {record.sensitivity_level} "
        f"| 可见性: {record.visibility} {vis_note} | 阅读状态: {render_tag}"
    )


@dataclass(frozen=True)
class UploadedArtifactResult:
    artifact: ArtifactRecord
    attachment_reference: AttachmentReference | None
    supplemental_entry: str


@dataclass(frozen=True)
class InspectedArtifactChunk:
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


class ArtifactService:
    """管理 DATA_DIR/artifacts/ 与 DATA_DIR/artifacts_rendered/ 双轨存储及 wisp_artifacts 台账。"""

    def __init__(
        self,
        repo: ArtifactRepository,
        *,
        data_dir: Path,
        policy: WispPolicySettings,
        client_event_hub: ClientEventHub | None = None,
    ) -> None:
        self._repo = repo
        self._data_dir = Path(data_dir).resolve()
        self._artifacts_root = (self._data_dir / "artifacts").resolve()
        # 不提前 resolve 末段，防止 artifacts_rendered 被替换为符号链接绕过目录边界校验。
        self._rendered_root_raw = self._data_dir / "artifacts_rendered"
        self._policy = policy
        self._client_event_hub = client_event_hub
        self._on_deleted: Callable[[str], Any] | None = None
        self._disk_coord_guard = threading.Lock()
        self._artifact_disk_locks: dict[str, list[Any]] = {}
        self._deleted_artifact_ids: OrderedDict[str, None] = OrderedDict()

    @property
    def artifacts_root(self) -> Path:
        return self._artifacts_root

    @property
    def artifacts_rendered_root(self) -> Path:
        return self._rendered_root_raw

    @property
    def max_upload_bytes(self) -> int:
        return self._policy.artifact_max_upload_bytes

    def bind_on_deleted(self, callback: Callable[[str], Any] | None) -> None:
        """绑定原件删除后的回调（用于即时取消在途渲染转换任务，兼容同步与异步回调）。"""
        self._on_deleted = callback

    def mark_artifact_deleted_in_memory(self, artifact_id: str) -> None:
        """线程安全记录原件已在内存中标记删除（有界 LRU，上限 10_000）。"""
        if not isinstance(artifact_id, str):
            return
        aid = artifact_id.strip()
        if not aid:
            return
        with self._disk_coord_guard:
            self._deleted_artifact_ids[aid] = None
            self._deleted_artifact_ids.move_to_end(aid)
            while len(self._deleted_artifact_ids) > _MAX_TRACKED_DELETED_IDS:
                self._deleted_artifact_ids.popitem(last=False)

    def is_artifact_deleted_in_memory(self, artifact_id: str) -> bool:
        """线程安全查询原件是否已在内存中标记删除。"""
        if not isinstance(artifact_id, str):
            return False
        aid = artifact_id.strip()
        if not aid:
            return False
        with self._disk_coord_guard:
            return aid in self._deleted_artifact_ids

    @contextmanager
    def _artifact_disk_lock(self, artifact_id: str) -> Iterator[None]:
        """按 artifact_id 管理的引用计数 RLock 池，协调并发落盘与删盘且零内存泄漏。"""
        key = artifact_id.strip() if isinstance(artifact_id, str) else ""
        if not key:
            yield
            return
        with self._disk_coord_guard:
            entry = self._artifact_disk_locks.get(key)
            if entry is None:
                lock = threading.RLock()
                self._artifact_disk_locks[key] = [lock, 1]
            else:
                lock = entry[0]
                entry[1] += 1
        try:
            lock.acquire()
            try:
                yield
            finally:
                lock.release()
        finally:
            with self._disk_coord_guard:
                entry = self._artifact_disk_locks.get(key)
                if entry is not None:
                    entry[1] -= 1
                    if entry[1] <= 0:
                        self._artifact_disk_locks.pop(key, None)

    def _require_rendered_root(self) -> Path:
        """校验渲染根目录非符号链接、非普通文件且严格落于 data_dir 之下（不自动建目录）。"""
        if self._rendered_root_raw.is_symlink():
            raise InvalidInputError("invalid_rendered_path", "渲染文件根目录不允许为符号链接。")
        if self._rendered_root_raw.exists() and not self._rendered_root_raw.is_dir():
            raise InvalidInputError("invalid_rendered_path", "渲染文件根目录不是有效目录。")
        resolved_root = self._rendered_root_raw.resolve()
        if resolved_root == self._data_dir or not resolved_root.is_relative_to(self._data_dir):
            raise InvalidInputError("invalid_rendered_path", "渲染文件根目录越界。")
        return resolved_root

    def safe_rendered_pdf_path(self, *, owner_employee_id: str, artifact_id: str) -> Path:
        """校验员工标识、UUID v4 与逐级非符号链接，返回确定性渲染 PDF 路径（不提前建目录）。"""
        emp_id = _validate_employee_id(owner_employee_id)
        try:
            aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        except ValueError as exc:
            raise InvalidInputError("invalid_artifact_id", str(exc)) from exc
        rendered_root = self._require_rendered_root()
        owner_dir = rendered_root / emp_id
        if owner_dir.is_symlink():
            raise InvalidInputError("invalid_owner_path", "员工渲染文件目录不允许为符号链接。")
        if owner_dir.exists() and not owner_dir.is_dir():
            raise InvalidInputError("invalid_owner_path", "员工渲染文件目录不是有效目录。")
        resolved_owner = owner_dir.resolve()
        if resolved_owner == rendered_root or not resolved_owner.is_relative_to(rendered_root):
            raise InvalidInputError("invalid_owner_path", "非法员工渲染文件存储路径。")
        candidate = resolved_owner / f"{aid}.pdf"
        if candidate.is_symlink():
            raise InvalidInputError("invalid_rendered_path", "渲染 PDF 目标路径不允许为符号链接。")
        if candidate.exists() and candidate.is_dir():
            raise InvalidInputError("invalid_rendered_path", "渲染 PDF 目标路径不能为目录。")
        resolved_candidate = candidate.resolve()
        if resolved_candidate.parent != resolved_owner or not resolved_candidate.is_relative_to(resolved_owner):
            raise InvalidInputError("invalid_rendered_path", "非法渲染 PDF 存储路径。")
        return resolved_candidate

    def resolve_existing_rendered_path(self, rendered_storage_uri: str) -> Path:
        """严格校验 file://、根目录与逐级非符号链接、is_relative_to 且为普通文件。"""
        if not isinstance(rendered_storage_uri, str) or not rendered_storage_uri.startswith("file://"):
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径不可用。")
        try:
            rendered_root = self._require_rendered_root()
        except InvalidInputError:
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 根目录不可用。") from None
        raw_str = rendered_storage_uri.removeprefix("file://")
        if not raw_str or _has_control_chars(raw_str):
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径不合法。")
        raw_path = Path(raw_str)
        if not raw_path.is_absolute() or ".." in raw_path.parts:
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径不合法。")
        if raw_path.is_relative_to(rendered_root):
            rel = raw_path.relative_to(rendered_root)
        elif raw_path.is_relative_to(self._rendered_root_raw):
            rel = raw_path.relative_to(self._rendered_root_raw)
        else:
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径越界。")
        if not rel.parts:
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径不合法。")

        cur = rendered_root
        for idx, part in enumerate(rel.parts):
            if not part or part in {".", ".."}:
                raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径不合法。")
            cur = cur / part
            if cur.is_symlink():
                raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 路径包含符号链接，已拒绝访问。")
            if idx < len(rel.parts) - 1 and cur.exists() and not cur.is_dir():
                raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 父路径不是有效目录。")

        resolved = cur.resolve()
        if resolved == rendered_root or not resolved.is_relative_to(rendered_root):
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径越界。")
        try:
            st = os.lstat(resolved)
        except OSError:
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 文件不存在。") from None
        if not stat.S_ISREG(st.st_mode):
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 目标不是普通文件。")
        return resolved

    def write_rendered_pdf_atomic(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        pdf_bytes: bytes,
    ) -> Path:
        """惰性建目录并通过同目录临时文件 fsync + os.replace + 目录 fsync 原子落盘渲染 PDF（全程按 artifact_id 加锁防删除竞态）。"""
        emp_id = _validate_employee_id(owner_employee_id)
        try:
            aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        except ValueError as exc:
            raise InvalidInputError("invalid_artifact_id", str(exc)) from exc

        with self._artifact_disk_lock(aid):
            if self.is_artifact_deleted_in_memory(aid):
                raise BusinessConflictError("artifact_deleted", "原件已删除，取消写入渲染 PDF。")

            target_path = self.safe_rendered_pdf_path(
                owner_employee_id=emp_id,
                artifact_id=aid,
            )
            self._data_dir.mkdir(parents=True, exist_ok=True)
            if self._rendered_root_raw.is_symlink():
                raise InvalidInputError("invalid_rendered_path", "渲染文件根目录不允许为符号链接。")
            self._rendered_root_raw.mkdir(exist_ok=True)
            rendered_root = self._require_rendered_root()

            owner_dir = target_path.parent
            if owner_dir.is_symlink():
                raise InvalidInputError("invalid_owner_path", "员工渲染文件目录不允许为符号链接。")
            if owner_dir == rendered_root or not owner_dir.is_relative_to(rendered_root):
                raise InvalidInputError("invalid_owner_path", "非法员工渲染文件存储路径。")
            owner_dir.mkdir(exist_ok=True)
            if owner_dir.is_symlink() or not owner_dir.is_dir():
                raise InvalidInputError("invalid_owner_path", "员工渲染文件目录不是有效目录。")
            if target_path.is_symlink():
                raise InvalidInputError("invalid_rendered_path", "渲染 PDF 目标路径不允许为符号链接。")

            tmp_path = owner_dir / f".wisp_render_tmp_{aid}_{secrets.token_hex(8)}.tmp"
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
            fd: int | None = None
            try:
                fd = os.open(str(tmp_path), flags, 0o600)
                _write_all_and_fsync(fd, pdf_bytes)
                os.close(fd)
                fd = None
                if target_path.is_symlink():
                    raise InvalidInputError("invalid_rendered_path", "渲染 PDF 目标路径不允许为符号链接。")
                os.replace(tmp_path, target_path)
                _fsync_dir_best_effort(owner_dir)
            except BaseException:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                _cleanup_empty_dirs_strict(owner_dir, stop_at=rendered_root)
                raise

            if self.is_artifact_deleted_in_memory(aid):
                self.cleanup_rendered_files(
                    owner_employee_id=emp_id,
                    artifact_id=aid,
                    rendered_storage_uri=f"file://{target_path}",
                )
                raise BusinessConflictError("artifact_deleted", "原件已删除，取消写入渲染 PDF。")
            return target_path

    def _safe_unlink_rendered_rel_parts(self, rendered_root: Path, rel_parts: tuple[str, ...]) -> None:
        if not rel_parts:
            return
        cur = rendered_root
        for idx, part in enumerate(rel_parts):
            if not part or part in {".", ".."}:
                return
            cur = cur / part
            if cur.is_symlink():
                return
            if idx < len(rel_parts) - 1 and cur.exists() and not cur.is_dir():
                return
        resolved = cur.resolve()
        if resolved == rendered_root or not resolved.is_relative_to(rendered_root):
            return
        try:
            st = os.lstat(resolved)
        except FileNotFoundError:
            _cleanup_empty_dirs_strict(resolved.parent, stop_at=rendered_root)
            return
        except OSError:
            return
        if stat.S_ISREG(st.st_mode):
            try:
                resolved.unlink(missing_ok=True)
            except OSError:
                logger.warning("cleanup_rendered_pdf_unlink_failed")
        _cleanup_empty_dirs_strict(resolved.parent, stop_at=rendered_root)

    def cleanup_rendered_files(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        rendered_storage_uri: str | None = None,
    ) -> None:
        """逐级检查非符号链接后在按 artifact_id 锁内删除渲染 PDF（含 URI 与确定性路径）并清理空员工子目录。"""
        lock_key = artifact_id.strip() if isinstance(artifact_id, str) else ""
        try:
            lock_key = ensure_uuid_v4(lock_key, field_name="artifact_id")
        except ValueError:
            pass

        with self._artifact_disk_lock(lock_key):
            if (
                self._rendered_root_raw.is_symlink()
                or not self._rendered_root_raw.exists()
                or not self._rendered_root_raw.is_dir()
            ):
                return
            try:
                rendered_root = self._require_rendered_root()
            except InvalidInputError:
                return

            if isinstance(rendered_storage_uri, str) and rendered_storage_uri.startswith("file://"):
                raw_str = rendered_storage_uri.removeprefix("file://")
                if raw_str and not _has_control_chars(raw_str):
                    raw_path = Path(raw_str)
                    if raw_path.is_absolute() and ".." not in raw_path.parts:
                        rel: Path | None = None
                        if raw_path.is_relative_to(rendered_root):
                            rel = raw_path.relative_to(rendered_root)
                        elif raw_path.is_relative_to(self._rendered_root_raw):
                            rel = raw_path.relative_to(self._rendered_root_raw)
                        if rel is not None and rel.parts:
                            self._safe_unlink_rendered_rel_parts(rendered_root, rel.parts)

            try:
                emp_id = _validate_employee_id(owner_employee_id)
                aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
            except (InvalidInputError, ValueError):
                return
            self._safe_unlink_rendered_rel_parts(rendered_root, (emp_id, f"{aid}.pdf"))

    def read_original_artifact_bytes(self, storage_uri: str) -> bytes:
        """读取原件磁盘字节（严格限制在 artifacts 根目录内且使用 O_NOFOLLOW）。"""
        file_path = self._resolve_existing_path(storage_uri)
        return _read_regular_file_no_follow(
            file_path,
            missing_code="artifact_file_missing",
            missing_message="原件文件不存在或不可读取。",
        )

    async def get_accessible_rendered_pdf_bytes(
        self,
        reader_employee_id: str,
        *,
        artifact_id: str,
    ) -> tuple[ArtifactRecord, bytes]:
        """实时鉴权并返回可供 PDFViewer 逐页视觉阅读的标准 PDF 字节。"""
        record = await self.get_accessible_artifact(reader_employee_id, artifact_id=artifact_id)
        if record.render_status == "ready" and record.rendered_storage_uri:
            rendered_path = self.resolve_existing_rendered_path(record.rendered_storage_uri)
            data = await asyncio.to_thread(
                _read_regular_file_no_follow,
                rendered_path,
                missing_code="rendered_pdf_missing",
                missing_message="标准渲染 PDF 文件不存在或不可读取。",
            )
            if not data.startswith(b"%PDF-"):
                raise BusinessConflictError(
                    "rendered_pdf_mismatch",
                    "标准渲染 PDF 文件头校验失败，已拒绝读取。",
                )
            expected_sha256 = (record.rendered_sha256 or "").strip().lower()
            if expected_sha256:
                actual_sha256 = hashlib.sha256(data).hexdigest()
                if actual_sha256 != expected_sha256:
                    raise BusinessConflictError(
                        "rendered_pdf_mismatch",
                        "标准渲染 PDF 校验摘要不一致，已拒绝读取。",
                    )
            return record, data

        if record.render_status == "ready":
            raise ResourceNotFoundError("rendered_pdf_missing", "标准渲染 PDF 存储路径缺失。")

        if record.render_status == "pending":
            raise BusinessConflictError(
                "render_pending",
                "文件仍在转换为标准阅读格式，请稍候再试。",
            )

        if record.render_status in {"skipped", "unsupported", "failed"}:
            if _is_pdf_artifact(record.mime_type, record.filename):
                orig_path = self._resolve_existing_path(record.storage_uri)
                data = await asyncio.to_thread(
                    _read_regular_file_no_follow,
                    orig_path,
                    missing_code="artifact_file_missing",
                    missing_message="原件 PDF 文件不存在或不可读取。",
                )
                if not data.startswith(b"%PDF-"):
                    raise BusinessPolicyError(
                        "render_unavailable",
                        "该 PDF 原件文件头无效或已损坏，暂无法按 PDF 逐页查看。",
                    )
                return record, data
            if _is_text_readable(record.mime_type, record.filename):
                raise BusinessPolicyError(
                    "render_unavailable",
                    "该文件为纯文本或 Markdown 原件且暂无标准 PDF 渲染件，请改用 inspect_artifact 分段查看内容。",
                )
            if record.render_status == "unsupported":
                raise BusinessPolicyError(
                    "render_unavailable",
                    "当前文件格式暂不支持视觉转换（已记入能力缺口），暂无法按 PDF 逐页查看。",
                )
            raise BusinessPolicyError(
                "render_unavailable",
                "该文件尚无可读的标准 PDF 渲染件，暂无法按 PDF 逐页查看。",
            )

        raise BusinessPolicyError(
            "render_unavailable",
            "该文件尚无可读的标准 PDF 渲染件，暂无法按 PDF 逐页查看。",
        )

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

    def _resolve_storage_path(self, storage_uri: str) -> Path:
        if not storage_uri.startswith("file://"):
            raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径不可用。")
        raw_path = Path(storage_uri.removeprefix("file://")).resolve()
        if not raw_path.is_relative_to(self._artifacts_root):
            raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径越界。")
        return raw_path

    def _resolve_existing_path(self, storage_uri: str) -> Path:
        raw_path = self._resolve_storage_path(storage_uri)
        if not raw_path.is_file():
            raise ResourceNotFoundError("artifact_file_missing", "原件文件不存在或不可读取。")
        return raw_path

    def _resolve_existing_regular_artifact_path(self, storage_uri: str) -> Path:
        """在 _resolve_existing_path 基础上额外校验逐级非符号链接与 O_NOFOLLOW 普通文件可读性。"""
        if not isinstance(storage_uri, str) or not storage_uri.startswith("file://"):
            raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径不可用。")
        if (self._data_dir / "artifacts").is_symlink():
            raise ResourceNotFoundError("artifact_file_missing", "原件根目录不允许为符号链接。")
        raw_str = storage_uri.removeprefix("file://")
        if not raw_str or _has_control_chars(raw_str):
            raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径不合法。")
        raw_path = Path(raw_str)
        if not raw_path.is_absolute() or ".." in raw_path.parts:
            raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径不合法。")

        resolved = self._resolve_existing_path(storage_uri)

        cur = raw_path
        while True:
            try:
                cur_resolved = cur.resolve()
            except OSError:
                raise ResourceNotFoundError("artifact_file_missing", "原件文件路径不可用。") from None
            if cur_resolved == self._artifacts_root:
                if cur.is_symlink():
                    raise ResourceNotFoundError("artifact_file_missing", "原件根目录不允许为符号链接。")
                break
            if not cur_resolved.is_relative_to(self._artifacts_root):
                raise ResourceNotFoundError("artifact_storage_unavailable", "原件存储路径越界。")
            if cur.is_symlink():
                raise ResourceNotFoundError("artifact_file_missing", "原件路径包含符号链接，已拒绝访问。")
            parent = cur.parent
            if parent == cur:
                break
            cur = parent

        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(resolved), flags)
        except OSError:
            raise ResourceNotFoundError("artifact_file_missing", "原件文件不存在或不可读取。") from None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ResourceNotFoundError("artifact_file_missing", "原件目标不是普通文件。")
        finally:
            os.close(fd)
        return resolved

    async def upload_artifact(
        self,
        owner_employee_id: str,
        *,
        filename: str,
        content_bytes: bytes,
        mime_type: str | None = None,
        sensitivity_level: ArtifactSensitivity | None = None,
        visibility: ArtifactVisibility = "private",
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
        raw_visibility = (visibility or "private").strip().lower()
        if raw_visibility not in VALID_ARTIFACT_VISIBILITIES:
            raise InvalidInputError("invalid_visibility", "原件可见性仅允许 private 或 shareable。")

        artifact_id = new_uuid_v4()
        sha256_hex = hashlib.sha256(content_bytes).hexdigest()
        target_path = self._safe_target_path(
            owner_employee_id=owner_employee_id,
            artifact_id=artifact_id,
            filename=safe_filename,
        )
        # 仅在实际上传时按需创建存储目录，避免启动或测试污染 data/。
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
                visibility=raw_visibility,  # type: ignore[arg-type]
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

    async def get_accessible_artifact(
        self,
        reader_employee_id: str,
        *,
        artifact_id: str,
    ) -> ArtifactRecord:
        """实时鉴权读取单件原件元数据：本人未删除 OR 任意同事 shareable 且未删除。"""
        try:
            record = await self._repo.get_accessible_for_reader(
                reader_employee_id=reader_employee_id,
                artifact_id=artifact_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if record is None:
            raise ResourceNotFoundError("artifact_not_found", "原件不存在、已删除或无权限访问。")
        return record

    async def get_accessible_artifact_file(
        self,
        reader_employee_id: str,
        *,
        artifact_id: str,
    ) -> tuple[ArtifactRecord, Path]:
        """实时鉴权并安全解析可访问原件的磁盘物理路径（严格防路径穿越）。"""
        record = await self.get_accessible_artifact(reader_employee_id, artifact_id=artifact_id)
        file_path = self._resolve_existing_path(record.storage_uri)
        return record, file_path

    async def inspect_artifact(
        self,
        reader_employee_id: str,
        *,
        artifact_id: str,
        chunk_index: int = 1,
        max_chars: int = 2000,
    ) -> InspectedArtifactChunk:
        """读取本人未删除原件（隐藏/公开均可）或任意同事未删除公开（shareable）原件。"""
        if chunk_index < 1:
            raise InvalidInputError("invalid_chunk_index", "分段序号 chunk_index 必须从 1 开始。")
        effective_max_chars = max(200, min(int(max_chars), self._policy.artifact_inspect_max_chars))
        try:
            record = await self._repo.get_accessible_for_reader(
                reader_employee_id=reader_employee_id,
                artifact_id=artifact_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if record is None:
            raise ResourceNotFoundError("artifact_not_found", "原件不存在、已删除或无权限访问。")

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
            if record.render_status == "ready":
                page_hint = (
                    f"（共 {record.rendered_page_count} 页）"
                    if record.rendered_page_count is not None and record.rendered_page_count > 0
                    else ""
                )
                excerpt = (
                    f"[非纯文本原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                    f"大小：{record.size_bytes} 字节。该文件已转换为标准可读 PDF{page_hint}，"
                    f'请改调 view_artifact_pdf(file_id="{record.artifact_id}") 逐页查看内容。'
                )
            elif record.render_status == "pending":
                excerpt = (
                    f"[非纯文本原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                    f"大小：{record.size_bytes} 字节。该文件正在转换为标准阅读格式（PDF），"
                    f'请稍候再调用 view_artifact_pdf(file_id="{record.artifact_id}") 查看。'
                )
            elif _is_pdf_artifact(record.mime_type, record.filename):
                excerpt = (
                    f"[PDF 原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                    f"大小：{record.size_bytes} 字节。该文件本身为 PDF，"
                    f'请改调 view_artifact_pdf(file_id="{record.artifact_id}") 逐页查看内容。'
                )
            elif record.render_status == "unsupported":
                excerpt = (
                    f"[二进制/媒体原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                    f"大小：{record.size_bytes} 字节。当前格式暂不支持视觉转换（已记入能力缺口）。"
                )
            else:
                excerpt = (
                    f"[二进制/媒体原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                    f"大小：{record.size_bytes} 字节（当前未启用离线正文抽取）。"
                )
            truncated = False

        return InspectedArtifactChunk(
            artifact_id=record.artifact_id,
            owner_employee_id=record.employee_id,
            owner_display_name=record.owner_display_name,
            owner_department=record.owner_department,
            filename=record.filename,
            mime_type=record.mime_type,
            visibility=record.visibility,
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
        visibility: ArtifactVisibility | None = None,
        limit: int = 50,
    ) -> list[ArtifactRecord]:
        try:
            return await self._repo.list_for_owner(
                owner_employee_id=owner_employee_id,
                include_withdrawn=include_withdrawn,
                visibility=visibility,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_public_artifacts(
        self,
        *,
        query: str | None = None,
        owner_name: str | None = None,
        owner_employee_id: str | None = None,
        limit: int = 30,
    ) -> list[ArtifactRecord]:
        """方案 B 全公司公开文件检索（仅 visibility='shareable' AND withdrawn_at IS NULL）。"""
        try:
            return await self._repo.list_public(
                query=query,
                owner_name=owner_name,
                owner_employee_id=owner_employee_id,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def get_public_artifact_meta(self, artifact_id: str) -> ArtifactRecord | None:
        """查询公开未删除原件元数据，供投递/回执显示文件名。"""
        try:
            return await self._repo.get_public_by_id(artifact_id)
        except Exception:
            return None

    async def update_visibility(
        self,
        owner_employee_id: str,
        *,
        artifact_id: str,
        visibility: ArtifactVisibility,
    ) -> ArtifactRecord:
        if visibility not in VALID_ARTIFACT_VISIBILITIES:
            raise InvalidInputError("invalid_visibility", "原件可见性仅允许 private 或 shareable。")
        try:
            updated = await self._repo.update_visibility(
                owner_employee_id=owner_employee_id,
                artifact_id=artifact_id,
                visibility=visibility,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if self._client_event_hub is not None and visibility == "private":
            self._client_event_hub.dismiss_by_resource_all(
                kind="show_artifact",
                resource_key="artifact_id",
                resource_id=updated.artifact_id,
                reason="deleted",
                exclude_employee_id=owner_employee_id,
            )
        return updated

    async def delete_artifact(
        self,
        owner_employee_id: str,
        *,
        artifact_id: str,
    ) -> tuple[ArtifactRecord, bool]:
        """本人真实删除：先提交库墓碑 withdrawn_at，标记内存删除、取消并协调等待在途渲染写线程退出后彻底删盘（幂等且不阻塞事件循环）。"""
        try:
            record, no_change = await self._repo.mark_deleted(
                owner_employee_id=owner_employee_id,
                artifact_id=artifact_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

        self.mark_artifact_deleted_in_memory(record.artifact_id)

        if self._on_deleted is not None:
            try:
                res = self._on_deleted(record.artifact_id)
                if inspect.isawaitable(res):
                    await res
            except Exception:
                logger.warning("artifact_on_deleted_callback_failed artifact_id=%s", record.artifact_id)

        def _unlink_original_under_lock() -> None:
            with self._artifact_disk_lock(record.artifact_id):
                try:
                    file_path = self._resolve_storage_path(record.storage_uri)
                    if not file_path.is_symlink():
                        file_path.unlink(missing_ok=True)
                except ResourceNotFoundError:
                    pass

        await asyncio.to_thread(_unlink_original_under_lock)

        owner = getattr(self._on_deleted, "__self__", None)
        waiter = getattr(owner, "wait_for_artifact_cleanup", None)
        if callable(waiter):
            try:
                wait_res = waiter(record.artifact_id)
                if inspect.isawaitable(wait_res):
                    await wait_res
            except Exception:
                logger.warning("artifact_wait_cleanup_failed artifact_id=%s", record.artifact_id)

        await asyncio.to_thread(
            self.cleanup_rendered_files,
            owner_employee_id=record.employee_id,
            artifact_id=record.artifact_id,
            rendered_storage_uri=record.rendered_storage_uri,
        )
        if self._client_event_hub is not None:
            self._client_event_hub.dismiss_by_resource_all(
                kind="show_artifact",
                resource_key="artifact_id",
                resource_id=record.artifact_id,
                reason="deleted",
            )
        return record, no_change

    async def list_artifacts_for_background(
        self,
        employee_id: str,
        *,
        include_withdrawn: bool = False,
        limit: int = 30,
    ) -> list[ArtifactRecord]:
        """后台/冻结分身（4A）只读查询目标员工未删除原件元数据列表（删除后彻底不可见）。"""
        _ = include_withdrawn
        safe_limit = max(1, min(int(limit), 100))
        try:
            return await self._repo.list_for_owner(
                owner_employee_id=employee_id,
                include_withdrawn=False,
                limit=safe_limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def get_artifact_meta_for_background(
        self,
        employee_id: str,
        artifact_id: str,
        *,
        include_withdrawn: bool = False,
    ) -> ArtifactRecord | None:
        """后台/冻结分身只读获取单件未删除原件元数据（用于读正文前校验 cutoff_at 与可见性）。"""
        _ = include_withdrawn
        try:
            return await self._repo.get_for_owner(
                owner_employee_id=employee_id,
                artifact_id=artifact_id,
                include_withdrawn=False,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def inspect_artifact_for_background(
        self,
        employee_id: str,
        artifact_id: str,
        *,
        offset: int = 0,
        max_chars: int = 2000,
    ) -> dict[str, object]:
        """后台/冻结分身（4A）按字符偏移只读分段查看目标员工未删除原件文本内容（不影响方案 A 受限评估）。"""
        if offset < 0:
            raise InvalidInputError("invalid_offset", "字符偏移 offset 不能为负数。")
        effective_max_chars = max(100, min(int(max_chars), self._policy.artifact_inspect_max_chars))
        try:
            record = await self._repo.get_for_owner(
                owner_employee_id=employee_id,
                artifact_id=artifact_id,
                include_withdrawn=False,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if record is None:
            raise ResourceNotFoundError("artifact_not_found", "原件不存在、已删除或无权限访问。")

        file_path = self._resolve_existing_path(record.storage_uri)
        is_text = _is_text_readable(record.mime_type, record.filename)
        if is_text:
            raw_text = file_path.read_bytes().decode("utf-8", errors="replace")
            total_chars = len(raw_text)
            if offset > total_chars:
                raise InvalidInputError("offset_out_of_range", f"偏移超出文件总字符数 {total_chars}。")
            end = min(total_chars, offset + effective_max_chars)
            content_chunk = raw_text[offset:end]
            has_more = end < total_chars
            next_offset = end if has_more else None
        else:
            total_chars = 0
            content_chunk = (
                f"[二进制/媒体原件摘要] 文件名：{record.filename}，MIME：{record.mime_type}，"
                f"大小：{record.size_bytes} 字节（当前未启用离线正文抽取）。"
            )
            has_more = False
            next_offset = None

        return {
            "artifact_id": record.artifact_id,
            "filename": record.filename,
            "mime_type": record.mime_type,
            "sensitivity_level": record.sensitivity_level,
            "visibility": record.visibility,
            "size_bytes": record.size_bytes,
            "is_text": is_text,
            "content_chunk": content_chunk,
            "offset": offset,
            "next_offset": next_offset,
            "has_more": has_more,
            "total_chars": total_chars,
        }

    async def list_sealed_artifact_fingerprints(
        self,
        owner_employee_id: str,
    ) -> list[tuple[str, tuple[str, ...]]]:
        """返回本人未删除且隐藏（private）或敏感（sensitive）原件的 ID 与文本特征片段，供出站防泄漏守卫校验。"""
        records = await self.list_artifacts(owner_employee_id, include_withdrawn=False, limit=200)
        fingerprints: list[tuple[str, tuple[str, ...]]] = []
        for rec in records:
            if rec.visibility == "shareable" and rec.sensitivity_level != "sensitive":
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

    async def build_sealed_text_guard_for_employees(
        self,
        employee_ids: Sequence[str],
    ) -> StreamingFileTextGuard:
        """为指定参与员工全部未删除的隐藏（private）或敏感文本原件构建有界流式防泄守卫（无数量/字节截断，无法核验即拒绝）。"""
        file_paths: list[Path] = []
        seen: set[str] = set()
        for raw_emp in employee_ids:
            emp_id = str(raw_emp or "").strip()
            if not emp_id or emp_id in seen:
                continue
            seen.add(emp_id)
            records = await self._repo.list_all_sealed_or_sensitive_for_owner(
                owner_employee_id=emp_id,
            )
            for rec in records:
                if not _is_text_readable(rec.mime_type, rec.filename):
                    continue
                try:
                    file_path = self._resolve_existing_path(rec.storage_uri)
                except Exception as exc:
                    raise ValueError(
                        "存在无法核验内容的隐藏或敏感原件，已阻止携带边理由 reason 提交。"
                    ) from exc
                file_paths.append(file_path)
        return StreamingFileTextGuard(file_paths)

    async def build_work_note_sealed_guard(
        self,
        owner_employee_id: str,
    ) -> tuple[tuple[str, ...], StreamingFileTextGuard]:
        """为工作笔记写前/共享与向后追溯脱敏构建全量隐藏或敏感原件守卫（无 200 条/64 KiB/100 行截断，无法核验即拒绝）。"""
        try:
            records = await self._repo.list_all_sealed_or_sensitive_for_owner(
                owner_employee_id=owner_employee_id,
            )
        except Exception as exc:
            raise BusinessPolicyError(
                "sealed_artifact_forbidden",
                "无法核验隐藏或敏感原件清单，已拒绝写入或公开共享。",
            ) from exc

        sealed_ids: list[str] = []
        seen_ids: set[str] = set()
        file_paths: list[Path] = []
        for rec in records:
            if rec.withdrawn_at is not None:
                continue
            if rec.visibility == "shareable" and rec.sensitivity_level != "sensitive":
                continue
            if rec.artifact_id not in seen_ids:
                seen_ids.add(rec.artifact_id)
                sealed_ids.append(rec.artifact_id)
            if not _is_text_readable(rec.mime_type, rec.filename):
                continue
            try:
                file_path = self._resolve_existing_path(rec.storage_uri)
            except Exception as exc:
                raise BusinessPolicyError(
                    "sealed_artifact_forbidden",
                    "存在无法核验内容的隐藏或敏感原件，已拒绝写入或公开共享。",
                ) from exc
            file_paths.append(file_path)
        return tuple(sealed_ids), StreamingFileTextGuard(file_paths)

    async def build_accessible_artifact_guard(
        self,
        reader_employee_id: str,
    ) -> tuple[tuple[str, ...], StreamingFileTextGuard, SealedTextGuard]:
        """为 report_user_need 外发前门禁构建当前员工前台全部可访问原件守卫（本人全部 + 全公司 shareable，绝不碰他人 private，失败 fail-closed）。"""
        try:
            records = await self._repo.list_all_accessible_for_reader(
                reader_employee_id=reader_employee_id,
            )
        except Exception as exc:
            raise BusinessPolicyError(
                "need_report_rejected",
                "脱敏校验未通过，未记录该需求。",
            ) from exc

        accessible_ids: list[str] = []
        seen_ids: set[str] = set()
        scoped_records: list[ArtifactRecord] = []
        for rec in records:
            if rec.withdrawn_at is not None:
                continue
            if rec.employee_id != reader_employee_id and rec.visibility != "shareable":
                continue
            scoped_records.append(rec)
            if rec.artifact_id not in seen_ids:
                seen_ids.add(rec.artifact_id)
                accessible_ids.append(rec.artifact_id)

        def _collect_guards_sync() -> tuple[StreamingFileTextGuard, SealedTextGuard]:
            file_paths: list[Path] = []
            pdf_guard = SealedTextGuard()
            for rec in scoped_records:
                if _is_text_readable(rec.mime_type, rec.filename):
                    try:
                        file_path = self._resolve_existing_regular_artifact_path(rec.storage_uri)
                    except Exception as exc:
                        raise BusinessPolicyError(
                            "need_report_rejected",
                            "脱敏校验未通过，未记录该需求。",
                        ) from exc
                    file_paths.append(file_path)

                if rec.render_status == "ready":
                    if not rec.rendered_storage_uri:
                        raise BusinessPolicyError(
                            "need_report_rejected",
                            "脱敏校验未通过，未记录该需求。",
                        )
                    try:
                        rendered_path = self.resolve_existing_rendered_path(rec.rendered_storage_uri)
                        rendered_bytes = _read_regular_file_no_follow(
                            rendered_path,
                            missing_code="rendered_pdf_missing",
                            missing_message="标准渲染 PDF 文件不存在或不可读取。",
                        )
                        rendered_text = _extract_pdf_text_bytes(rendered_bytes)
                    except BusinessPolicyError:
                        raise
                    except Exception as exc:
                        raise BusinessPolicyError(
                            "need_report_rejected",
                            "脱敏校验未通过，未记录该需求。",
                        ) from exc
                    if rendered_text:
                        pdf_guard.register_chunk(
                            rec.employee_id,
                            f"{rec.artifact_id}:rendered",
                            offset=0,
                            content_chunk=rendered_text,
                        )

                if _is_pdf_artifact(rec.mime_type, rec.filename):
                    try:
                        orig_pdf_path = self._resolve_existing_regular_artifact_path(rec.storage_uri)
                        orig_pdf_bytes = _read_regular_file_no_follow(
                            orig_pdf_path,
                            missing_code="artifact_file_missing",
                            missing_message="原件 PDF 文件不存在或不可读取。",
                        )
                    except Exception as exc:
                        raise BusinessPolicyError(
                            "need_report_rejected",
                            "脱敏校验未通过，未记录该需求。",
                        ) from exc
                    try:
                        orig_pdf_text = _extract_pdf_text_bytes(orig_pdf_bytes)
                    except ImportError as exc:
                        raise BusinessPolicyError(
                            "need_report_rejected",
                            "脱敏校验未通过，未记录该需求。",
                        ) from exc
                    except Exception:
                        orig_pdf_text = ""
                    if orig_pdf_text:
                        pdf_guard.register_chunk(
                            rec.employee_id,
                            f"{rec.artifact_id}:original",
                            offset=0,
                            content_chunk=orig_pdf_text,
                        )
            return StreamingFileTextGuard(file_paths), pdf_guard

        file_guard, pdf_guard = await asyncio.to_thread(_collect_guards_sync)
        return tuple(accessible_ids), file_guard, pdf_guard

    async def resolve_chat_artifacts(
        self,
        reader_employee_id: str,
        artifact_ids: Sequence[str],
    ) -> tuple[tuple[AttachmentReference, ...], str, list[ArtifactRecord], str | None]:
        """校验本人未删除或同事公开未删除附件，返回 (媒体引用, supplemental 文本, 记录列表, 首个失效 ID)。"""
        if not artifact_ids:
            return (), "", [], None
        refs: list[AttachmentReference] = []
        records: list[ArtifactRecord] = []
        lines = ["本轮上传/关联的附件清单（需查阅纯文本请调用 inspect_artifact，需逐页查看版式/PDF 请调用 view_artifact_pdf）："]
        seen: set[str] = set()
        for aid in artifact_ids:
            if aid in seen:
                continue
            seen.add(aid)
            try:
                record = await self._repo.get_accessible_for_reader(
                    reader_employee_id=reader_employee_id,
                    artifact_id=aid,
                )
            except Exception as exc:
                raise map_repository_error(exc) from exc
            if record is None:
                return (), "", [], aid
            records.append(record)
            media_type = _media_type_for_mime(record.mime_type)
            if media_type is not None:
                refs.append(AttachmentReference(type=media_type, file_id=record.artifact_id))
            lines.append(format_artifact_supplemental(record, reader_employee_id=reader_employee_id))
        return tuple(refs), "\n".join(lines), records, None

    async def build_message_attachments_for_ids(
        self,
        owner_employee_id: str,
        artifact_ids: Sequence[str],
    ) -> tuple[tuple[AttachmentReference, ...], str]:
        """校验本人未删除或同事公开未删除附件并生成媒体 AttachmentReference 与轻量 supplemental 块。"""
        refs, text, _records, missing_id = await self.resolve_chat_artifacts(
            owner_employee_id,
            artifact_ids,
        )
        if missing_id is not None:
            raise ResourceNotFoundError("artifact_not_found", "关联附件不存在、已删除或无权限访问。")
        return refs, text
