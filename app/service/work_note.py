"""个人工作笔记文件系统服务：沙盒路径校验、原子落盘与回滚、全 6 模式编辑、防泄守卫与轻索引查询。"""

from __future__ import annotations

import errno
import hashlib
import logging
import os
import re
import secrets
import stat
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from app.config.wisp import WispPolicySettings
from app.model import (
    CorrectWorkNoteResult,
    CreateWorkNoteResult,
    NoteVisibility,
    SealedTextGuard,
    StreamingFileTextGuard,
    VALID_NOTE_VISIBILITIES,
    VALID_WORK_NOTE_EDIT_MODES,
    WithdrawResult,
    WorkNoteEditMode,
    WorkNoteRecord,
    WorkNoteSearchHit,
    WorkNoteSlice,
    ensure_utc_datetime,
    new_uuid_v4,
)
from app.repository.work_note import WorkNoteRepository

from .errors import (
    BusinessConflictError,
    BusinessPolicyError,
    InvalidInputError,
    ResourceNotFoundError,
    ServiceError,
    ServiceUnavailableError,
    map_repository_error,
)

if TYPE_CHECKING:
    from .artifact import ArtifactService

logger = logging.getLogger(__name__)

_SCHEME_OR_DRIVE_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")
_SAFE_CATEGORY_RE = re.compile(r"[^a-zA-Z0-9_-]")
_INVALID_EMP_ID_CHARS = frozenset({"\x00", "/", "\\", ":"})
_MAX_PATH_LENGTH = 512
_MAX_TITLE_LENGTH = 200
_MAX_DESCRIPTION_LENGTH = 500
_MAX_CATEGORY_LENGTH = 64
_MAX_TAGS = 20
_MAX_SEARCH_HITS_PER_FILE = 5
_DEFAULT_READ_LINES = 120
_NEED_REPORT_REJECTED_REASON = "脱敏校验未通过，未记录该需求。"


def _has_control_chars(text: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in text)


def _normalize_text(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _split_lines(text: str) -> list[str]:
    """统一按 LF 切分（与迁移 009 SQL 行计数表达式完全一致，且 "\\n".join 无损还原）。"""
    if text == "":
        return []
    return text.split("\n")


def _compute_text_stats(normalized_text: str) -> tuple[bytes, str, int, int]:
    raw_bytes = normalized_text.encode("utf-8")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    size_bytes = len(raw_bytes)
    line_count = len(_split_lines(normalized_text))
    return raw_bytes, digest, size_bytes, line_count


def _derive_idempotency_key(*, owner_employee_id: str, prefix: str, parts: Sequence[str]) -> str:
    digest = hashlib.sha256("\x1f".join((owner_employee_id, prefix, *parts)).encode("utf-8")).hexdigest()
    return f"{prefix}:{digest[:32]}"


def _count_overlapping_occurrences(haystack: str, needle: str) -> int:
    """按 start = idx + 1 统计允许重叠的子串命中次数。"""
    if not needle:
        return 0
    count = 0
    start = 0
    while True:
        idx = haystack.find(needle, start)
        if idx < 0:
            break
        count += 1
        start = idx + 1
    return count


def _sanitize_meta_line(text: str, *, max_len: int) -> str:
    return text.replace("\r", " ").replace("\n", " ").strip()[:max_len]


def _derive_title(normalized_content: str, relative_path: str) -> str:
    for line in _split_lines(normalized_content):
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            heading = stripped.lstrip("#").strip()
            if heading:
                return heading[:_MAX_TITLE_LENGTH]
        return stripped[:_MAX_TITLE_LENGTH]
    return Path(relative_path).stem[:_MAX_TITLE_LENGTH]


def _derive_description(normalized_content: str) -> str:
    for line in _split_lines(normalized_content):
        stripped = line.strip().lstrip("#").strip()
        if stripped:
            return stripped[:_MAX_TITLE_LENGTH]
    return "工作笔记"


def _make_match_snippet(line: str, needle_lower: str, *, max_len: int = 200) -> str:
    cleaned = line.replace("\r", " ").replace("\n", " ").strip()
    if len(cleaned) <= max_len:
        return cleaned
    idx = cleaned.lower().find(needle_lower)
    if idx < 0:
        return cleaned[: max_len - 1] + "…"
    half = max(20, (max_len - len(needle_lower)) // 2)
    start = max(0, idx - half)
    end = min(len(cleaned), start + max_len)
    if end - start < max_len:
        start = max(0, end - max_len)
    prefix = "…" if start > 0 else ""
    suffix = "…" if end < len(cleaned) else ""
    return f"{prefix}{cleaned[start:end]}{suffix}"


def _clean_tags(tags: Sequence[str]) -> tuple[str, ...]:
    cleaned = tuple(dict.fromkeys(t.strip() for t in tags if t and t.strip()))
    if len(cleaned) > _MAX_TAGS:
        raise InvalidInputError("too_many_tags", f"标签数量不能超过 {_MAX_TAGS} 个。")
    return cleaned


def _validate_category(category: str) -> str:
    cleaned = category.strip()
    if not cleaned or len(cleaned) > _MAX_CATEGORY_LENGTH:
        raise InvalidInputError("invalid_category", f"类别必须为 1..{_MAX_CATEGORY_LENGTH} 字符。")
    return cleaned


def normalize_relative_path(raw_path: str) -> str:
    """规范化并严格校验工作笔记相对路径（仅允许小写 .md，严防穿越/隐藏段/协议/盘符）。"""
    if not isinstance(raw_path, str):
        raise InvalidInputError("invalid_note_path", "笔记路径必须是字符串。")
    if _has_control_chars(raw_path):
        raise InvalidInputError("invalid_note_path", "笔记路径不允许包含控制字符或空字节。")
    path = raw_path.strip()
    if not path:
        raise InvalidInputError("invalid_note_path", "笔记路径不能为空。")
    if len(path) > _MAX_PATH_LENGTH:
        raise InvalidInputError("invalid_note_path", f"笔记路径长度不能超过 {_MAX_PATH_LENGTH} 字符。")
    if "\\" in path:
        raise InvalidInputError("invalid_note_path", "笔记路径仅允许使用正斜杠 / 分隔。")
    if "://" in path or _SCHEME_OR_DRIVE_RE.match(path):
        raise InvalidInputError("invalid_note_path", "笔记路径不允许包含 URL 协议或盘符。")
    if path.startswith("/") or path.endswith("/"):
        raise InvalidInputError("invalid_note_path", "笔记路径不允许以前导或尾随 / 开头或结尾。")
    segments = path.split("/")
    for seg in segments:
        if not seg or seg in {".", ".."} or seg.startswith("."):
            raise InvalidInputError("invalid_note_path", "笔记路径包含非法段、空段或隐藏段。")
    if not path.endswith(".md"):
        raise InvalidInputError("invalid_note_path", "工作笔记文件必须以小写 .md 结尾。")
    return path


def normalize_dir_prefix(raw_prefix: str | None) -> str | None:
    """规范化并校验目录前缀过滤条件，返回带尾随 / 的安全前缀（空值返回 None）。"""
    if raw_prefix is None:
        return None
    if not isinstance(raw_prefix, str):
        raise InvalidInputError("invalid_dir_prefix", "目录前缀必须是字符串。")
    if _has_control_chars(raw_prefix):
        raise InvalidInputError("invalid_dir_prefix", "目录前缀不允许包含控制字符或空字节。")
    prefix = raw_prefix.strip()
    if not prefix:
        return None
    if "\\" in prefix:
        raise InvalidInputError("invalid_dir_prefix", "目录前缀仅允许使用正斜杠 / 分隔。")
    if "://" in prefix or _SCHEME_OR_DRIVE_RE.match(prefix):
        raise InvalidInputError("invalid_dir_prefix", "目录前缀不允许包含 URL 协议或盘符。")
    if prefix.startswith("/"):
        raise InvalidInputError("invalid_dir_prefix", "目录前缀不允许使用绝对路径。")
    trimmed = prefix[:-1] if prefix.endswith("/") else prefix
    if not trimmed:
        raise InvalidInputError("invalid_dir_prefix", "目录前缀不能为空。")
    segments = trimmed.split("/")
    for seg in segments:
        if not seg or seg in {".", ".."} or seg.startswith("."):
            raise InvalidInputError("invalid_dir_prefix", "目录前缀包含非法段、空段或隐藏段。")
    normalized = "/".join(segments) + "/"
    if len(normalized) > _MAX_PATH_LENGTH:
        raise InvalidInputError("invalid_dir_prefix", f"目录前缀长度不能超过 {_MAX_PATH_LENGTH} 字符。")
    return normalized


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


def _cleanup_empty_dirs(start_dir: Path, *, stop_at: Path) -> None:
    """仅向上清理严格位于 emp_root 内部的空子目录，遇符号链接或非空立即停止。"""
    cur = start_dir
    while cur != stop_at and cur.is_relative_to(stop_at):
        if cur.is_symlink():
            break
        try:
            cur.rmdir()
        except OSError:
            break
        cur = cur.parent


def _read_bytes_no_follow(path: Path) -> bytes:
    """禁止跟随符号链接读取普通文件内容。"""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except FileNotFoundError:
        raise ResourceNotFoundError("note_file_missing", "工作笔记文件不存在。") from None
    except OSError:
        raise InvalidInputError("invalid_note_path", "工作笔记路径不可读取或存在符号链接。") from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ResourceNotFoundError("note_file_missing", "工作笔记目标不是普通文件。")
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


class WorkNoteService:
    """封装 wisp_work_notes 轻索引仓储与 data/work_notes/<employee_id>/ 沙盒文件系统。"""

    def __init__(
        self,
        repo: WorkNoteRepository,
        *,
        data_dir: Path | None = None,
        policy: WispPolicySettings | None = None,
        artifact_service: ArtifactService | None = None,
    ) -> None:
        self._repo = repo
        self._policy = policy or WispPolicySettings()
        self._artifact_service = artifact_service
        if data_dir is not None:
            self._data_dir: Path | None = Path(data_dir).resolve()
            self._notes_root: Path | None = self._data_dir / "work_notes"
        elif artifact_service is not None and getattr(artifact_service, "artifacts_root", None) is not None:
            self._data_dir = Path(artifact_service.artifacts_root).parent.resolve()
            self._notes_root = self._data_dir / "work_notes"
        else:
            self._data_dir = None
            self._notes_root = None

    @property
    def notes_root(self) -> Path | None:
        return self._notes_root

    def _require_notes_root(self) -> Path:
        if self._notes_root is None or self._data_dir is None:
            raise ServiceUnavailableError(
                "work_notes_root_not_configured",
                "工作笔记文件根目录未配置，拒绝执行磁盘读写。",
            )
        if self._notes_root.is_symlink():
            raise InvalidInputError("invalid_note_path", "工作笔记根目录不允许为符号链接。")
        if self._notes_root.exists() and not self._notes_root.is_dir():
            raise InvalidInputError("invalid_note_path", "工作笔记根目录不是有效目录。")
        resolved_root = self._notes_root.resolve()
        if resolved_root == self._data_dir or not resolved_root.is_relative_to(self._data_dir):
            raise InvalidInputError("invalid_note_path", "工作笔记根目录越界。")
        return resolved_root

    def _resolve_employee_root(self, employee_id: str) -> Path:
        notes_root = self._require_notes_root()
        emp_id = _validate_employee_id(employee_id)
        candidate = notes_root / emp_id
        if candidate.is_symlink():
            raise InvalidInputError("invalid_owner_path", "员工工作笔记目录不允许为符号链接。")
        resolved = candidate.resolve()
        if resolved == notes_root or not resolved.is_relative_to(notes_root):
            raise InvalidInputError("invalid_owner_path", "非法员工工作笔记存储路径。")
        return resolved

    def _resolve_note_path(self, employee_id: str, relative_path: str) -> tuple[Path, Path]:
        """校验全路径每一级非符号链接且 resolve() 后严格落入 emp_root 内。"""
        norm_rel = normalize_relative_path(relative_path)
        emp_root = self._resolve_employee_root(employee_id)
        cur = emp_root
        parts = norm_rel.split("/")
        for idx, part in enumerate(parts):
            cur = cur / part
            if cur.is_symlink():
                raise InvalidInputError("invalid_note_path", "工作笔记路径包含符号链接，已拒绝访问。")
            if idx < len(parts) - 1 and cur.exists() and not cur.is_dir():
                raise InvalidInputError("invalid_note_path", "目标父路径不是有效目录。")
        resolved = cur.resolve()
        if resolved == emp_root or not resolved.is_relative_to(emp_root):
            raise InvalidInputError("invalid_note_path", "工作笔记目标路径越界。")
        return emp_root, resolved

    def _ensure_parent_dirs_safe(self, target_path: Path, *, emp_root: Path) -> None:
        notes_root = self._require_notes_root()
        assert self._data_dir is not None
        assert self._notes_root is not None
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._notes_root.mkdir(exist_ok=True)
        if self._notes_root.is_symlink() or not self._notes_root.is_dir():
            raise InvalidInputError("invalid_note_path", "工作笔记根目录不允许为符号链接。")
        if emp_root.is_symlink():
            raise InvalidInputError("invalid_owner_path", "员工工作笔记目录不允许为符号链接。")
        if emp_root == notes_root or not emp_root.is_relative_to(notes_root):
            raise InvalidInputError("invalid_owner_path", "非法员工工作笔记存储路径。")
        emp_root.mkdir(exist_ok=True)
        if emp_root.is_symlink():
            raise InvalidInputError("invalid_owner_path", "员工工作笔记目录不允许为符号链接。")
        rel = target_path.parent.relative_to(emp_root)
        cur = emp_root
        for part in rel.parts:
            cur = cur / part
            if cur.is_symlink():
                raise InvalidInputError("invalid_note_path", "目标父目录包含符号链接，已拒绝写入。")
            if cur.exists() and not cur.is_dir():
                raise InvalidInputError("invalid_note_path", "目标父路径不是有效目录。")
            cur.mkdir(exist_ok=True)

    def _atomic_write_bytes(self, target_path: Path, data: bytes, *, emp_root: Path) -> None:
        self._ensure_parent_dirs_safe(target_path, emp_root=emp_root)
        if target_path.is_symlink():
            raise InvalidInputError("invalid_note_path", "目标文件为符号链接，已拒绝写入。")
        tmp_path = target_path.parent / f".wisp_note_tmp_{secrets.token_hex(8)}.tmp"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd: int | None = None
        try:
            fd = os.open(str(tmp_path), flags, 0o600)
            _write_all_and_fsync(fd, data)
            os.close(fd)
            fd = None
            os.replace(tmp_path, target_path)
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
            raise

    def _validate_bytes_limit(self, raw_bytes: bytes) -> None:
        if len(raw_bytes) > self._policy.work_note_max_bytes:
            raise InvalidInputError(
                "note_too_large",
                f"工作笔记大小超出上限（{self._policy.work_note_max_bytes} 字节）。",
            )

    def _read_normalized_text(self, employee_id: str, relative_path: str) -> tuple[Path, Path, bytes, str]:
        emp_root, target_path = self._resolve_note_path(employee_id, relative_path)
        raw_bytes = _read_bytes_no_follow(target_path)
        text = _normalize_text(raw_bytes.decode("utf-8", errors="replace"))
        return emp_root, target_path, raw_bytes, text

    def _inspect_delete_target(self, owner_employee_id: str, relative_path: str) -> tuple[bool, Path, Path]:
        """逐段检查删除目标及父路径是否包含符号链接（不依赖异常吞并）。"""
        if self._notes_root is None or self._data_dir is None:
            raise ServiceUnavailableError(
                "work_notes_root_not_configured",
                "工作笔记文件根目录未配置，拒绝执行磁盘读写。",
            )
        emp_id = _validate_employee_id(owner_employee_id)
        norm_rel = normalize_relative_path(relative_path)
        if self._notes_root.is_symlink():
            return True, self._notes_root, self._notes_root / emp_id / norm_rel
        notes_root = self._require_notes_root()
        emp_candidate = notes_root / emp_id
        if emp_candidate.is_symlink():
            return True, emp_candidate, emp_candidate / norm_rel
        emp_root = emp_candidate.resolve()
        if emp_root == notes_root or not emp_root.is_relative_to(notes_root):
            raise InvalidInputError("invalid_owner_path", "非法员工工作笔记存储路径。")
        cur = emp_root
        for part in norm_rel.split("/"):
            cur = cur / part
            if cur.is_symlink():
                return True, emp_root, cur
        resolved = cur.resolve()
        if resolved == emp_root or not resolved.is_relative_to(emp_root):
            raise InvalidInputError("invalid_note_path", "工作笔记目标路径越界。")
        return False, emp_root, resolved

    def _verify_disk_matches_record(
        self,
        record: WorkNoteRecord,
        raw_bytes: bytes,
        normalized_text: str,
    ) -> None:
        """强校验磁盘字节与索引记录的 sha256、size_bytes、line_count 完全一致。"""
        expected_sha256 = (record.sha256 or "").strip().lower()
        actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        if (
            not expected_sha256
            or actual_sha256 != expected_sha256
            or len(raw_bytes) != int(record.size_bytes)
            or len(_split_lines(normalized_text)) != int(record.line_count)
        ):
            raise BusinessConflictError(
                "note_content_mismatch",
                "工作笔记磁盘正文与索引版本或校验摘要不一致，已拒绝返回。",
            )

    async def _reverify_record_unchanged(
        self,
        record: WorkNoteRecord,
        *,
        require_shareable: bool = False,
        require_owner_employee_id: str | None = None,
        require_reader_employee_id: str | None = None,
        cutoff_at: datetime | None = None,
    ) -> WorkNoteRecord:
        """读盘后复查索引状态、权限、冻结边界与快照一致性，防止 TOCTOU 返回错版或越权正文。"""
        try:
            latest = await self._repo.get_for_owner(
                owner_employee_id=record.employee_id,
                note_id=record.note_id,
                include_withdrawn=True,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if latest is None or latest.withdrawn_at is not None:
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
        if require_owner_employee_id is not None and latest.employee_id != require_owner_employee_id:
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
        if (
            require_reader_employee_id is not None
            and latest.employee_id != require_reader_employee_id
            and latest.visibility != "shareable"
        ):
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
        if require_shareable and latest.visibility != "shareable":
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
        if cutoff_at is not None:
            safe_cutoff = ensure_utc_datetime(cutoff_at)
            latest_created = ensure_utc_datetime(latest.created_at)
            latest_updated = ensure_utc_datetime(latest.updated_at)
            if safe_cutoff is not None and (
                (latest_created is not None and latest_created > safe_cutoff)
                or (latest_updated is not None and latest_updated > safe_cutoff)
            ):
                raise ResourceNotFoundError(
                    "note_not_found",
                    "笔记晚于冻结时间边界或已在冻结后变更，不可读取。",
                )
        if (
            latest.version != record.version
            or latest.relative_path != record.relative_path
            or (latest.sha256 or "").strip().lower() != (record.sha256 or "").strip().lower()
            or int(latest.size_bytes) != int(record.size_bytes)
            or int(latest.line_count) != int(record.line_count)
            or latest.visibility != record.visibility
        ):
            raise BusinessConflictError(
                "note_content_mismatch",
                "工作笔记磁盘正文与索引版本或校验摘要不一致，已拒绝返回。",
            )
        return latest

    async def _read_verified_text_for_record(
        self,
        record: WorkNoteRecord,
        *,
        require_shareable: bool = False,
        require_owner_employee_id: str | None = None,
        require_reader_employee_id: str | None = None,
        cutoff_at: datetime | None = None,
    ) -> tuple[Path, Path, bytes, str, WorkNoteRecord]:
        emp_root, target_path, raw_bytes, normalized_text = self._read_normalized_text(
            record.employee_id,
            record.relative_path,
        )
        self._verify_disk_matches_record(record, raw_bytes, normalized_text)
        latest = await self._reverify_record_unchanged(
            record,
            require_shareable=require_shareable,
            require_owner_employee_id=require_owner_employee_id,
            require_reader_employee_id=require_reader_employee_id,
            cutoff_at=cutoff_at,
        )
        return emp_root, target_path, raw_bytes, normalized_text, latest

    async def _slice_record_verified(
        self,
        record: WorkNoteRecord,
        *,
        start_line: int = 1,
        end_line: int | None = None,
        require_shareable: bool = False,
        require_owner_employee_id: str | None = None,
        require_reader_employee_id: str | None = None,
        cutoff_at: datetime | None = None,
    ) -> WorkNoteSlice:
        if start_line < 1:
            raise InvalidInputError("invalid_line_range", "start_line 必须 >= 1。")
        if end_line is not None and end_line < start_line:
            raise InvalidInputError("invalid_line_range", "end_line 不能小于 start_line。")
        _emp_root, _target_path, _raw_bytes, full_text, latest = await self._read_verified_text_for_record(
            record,
            require_shareable=require_shareable,
            require_owner_employee_id=require_owner_employee_id,
            require_reader_employee_id=require_reader_employee_id,
            cutoff_at=cutoff_at,
        )
        all_lines = _split_lines(full_text)
        total_lines = len(all_lines)
        if total_lines == 0:
            return WorkNoteSlice(
                note=replace(latest, content=""),
                start_line=1,
                end_line=0,
                total_lines=0,
                has_more=False,
                lines=(),
                raw_text="",
            )
        if start_line > total_lines:
            raise InvalidInputError(
                "line_out_of_range",
                f"起始行 {start_line} 超出文件总行数 {total_lines}。",
            )
        max_window = int(self._policy.work_note_read_max_lines)
        if end_line is None:
            requested_end = start_line + min(_DEFAULT_READ_LINES, max_window) - 1
        else:
            requested_end = min(end_line, start_line + max_window - 1)
        actual_end = min(total_lines, requested_end)
        slice_lines = tuple((idx, all_lines[idx - 1]) for idx in range(start_line, actual_end + 1))
        raw_text = "\n".join(line_text for _ln, line_text in slice_lines)
        return WorkNoteSlice(
            note=replace(latest, content=raw_text),
            start_line=start_line,
            end_line=actual_end,
            total_lines=total_lines,
            has_more=actual_end < total_lines,
            lines=slice_lines,
            raw_text=raw_text,
        )

    async def _resolve_owner_target(
        self,
        owner_employee_id: str,
        *,
        note_id: str | None = None,
        relative_path: str | None = None,
        include_withdrawn: bool = False,
    ) -> WorkNoteRecord:
        has_id = note_id is not None and bool(note_id.strip())
        has_path = relative_path is not None and bool(relative_path.strip())
        if has_id == has_path:
            raise InvalidInputError("invalid_target", "note_id 与 relative_path 必须且只能提供其一。")
        if has_id:
            record = await self._repo.get_for_owner(
                owner_employee_id=owner_employee_id,
                note_id=note_id.strip(),  # type: ignore[union-attr]
                include_withdrawn=include_withdrawn,
            )
        else:
            norm_path = normalize_relative_path(relative_path)  # type: ignore[arg-type]
            record = await self._repo.get_by_path_for_owner(
                owner_employee_id=owner_employee_id,
                relative_path=norm_path,
                include_withdrawn=include_withdrawn,
            )
        if record is None:
            raise ResourceNotFoundError("note_not_found", "笔记不存在或无权限操作。")
        return record

    async def _assert_no_sealed_artifact_leak(self, owner_employee_id: str, *texts: str) -> None:
        """写入、编辑或切换为 shareable 前全量流式拦截隐藏或敏感原件 ID 与正文片段（fail-closed）。"""
        non_empty = [t for t in texts if t and t.strip()]
        if self._artifact_service is None or not non_empty:
            return
        try:
            sealed_ids, text_guard = await self._artifact_service.build_work_note_sealed_guard(
                owner_employee_id
            )
        except BusinessPolicyError:
            raise
        except Exception as exc:
            raise BusinessPolicyError(
                "sealed_artifact_forbidden",
                "无法核验隐藏或敏感原件清单，已拒绝写入或公开共享。",
            ) from exc

        candidates = list(non_empty)
        if len(non_empty) > 1:
            candidates.append("\n".join(non_empty))

        for raw_id in sealed_ids:
            sid = (raw_id or "").strip().lower()
            if not sid:
                continue
            compact_sid = sid.replace("-", "")
            for cand in candidates:
                lowered = cand.lower()
                if sid in lowered or (compact_sid and compact_sid in lowered):
                    raise BusinessPolicyError(
                        "sealed_artifact_forbidden",
                        "检测到隐藏或敏感原件引用，禁止写入或切换为可共享笔记。",
                    )

        try:
            leaked = text_guard.find_leak(candidates)
        except ValueError as exc:
            raise BusinessPolicyError(
                "sealed_artifact_forbidden",
                "存在无法核验内容的隐藏或敏感原件，已拒绝写入或公开共享。",
            ) from exc
        if leaked:
            raise BusinessPolicyError(
                "sealed_artifact_forbidden",
                "检测到隐藏或敏感原件正文片段，禁止写入或切换为可共享笔记。",
            )

    async def build_private_note_guard(
        self,
        owner_employee_id: str,
    ) -> tuple[tuple[str, ...], StreamingFileTextGuard, SealedTextGuard]:
        """为 report_user_need 外发前门禁构建本人全量未删除私密工作笔记防泄守卫（零越权、fail-closed）。"""
        try:
            emp_id = _validate_employee_id(owner_employee_id)
            records = await self._repo.list_all_private_for_owner(
                owner_employee_id=emp_id,
            )
        except Exception as exc:
            raise BusinessPolicyError(
                "need_report_rejected",
                _NEED_REPORT_REJECTED_REASON,
            ) from exc

        private_note_ids: list[str] = []
        seen_ids: set[str] = set()
        file_paths: list[Path] = []
        meta_guard = SealedTextGuard()

        for rec in records:
            if (
                rec.withdrawn_at is not None
                or rec.visibility != "private"
                or rec.employee_id != emp_id
            ):
                continue
            if rec.note_id in seen_ids:
                continue
            seen_ids.add(rec.note_id)
            private_note_ids.append(rec.note_id)

            try:
                _emp_root, target_path = self._resolve_note_path(
                    emp_id,
                    rec.relative_path,
                )
                st = os.lstat(target_path)
                if not stat.S_ISREG(st.st_mode):
                    raise BusinessPolicyError(
                        "need_report_rejected",
                        _NEED_REPORT_REJECTED_REASON,
                    )
                flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
                fd = os.open(str(target_path), flags)
                try:
                    fst = os.fstat(fd)
                    if not stat.S_ISREG(fst.st_mode):
                        raise BusinessPolicyError(
                            "need_report_rejected",
                            _NEED_REPORT_REJECTED_REASON,
                        )
                finally:
                    os.close(fd)
            except BusinessPolicyError:
                raise
            except Exception as exc:
                raise BusinessPolicyError(
                    "need_report_rejected",
                    _NEED_REPORT_REJECTED_REASON,
                ) from exc

            file_paths.append(target_path)

            meta_parts: list[str] = []
            if isinstance(rec.title, str) and rec.title.strip():
                meta_parts.append(rec.title.strip())
            if isinstance(rec.description, str) and rec.description.strip():
                cleaned_desc = rec.description.strip()
                if cleaned_desc not in meta_parts:
                    meta_parts.append(cleaned_desc)
            if meta_parts:
                meta_guard.register_chunk(
                    emp_id,
                    rec.note_id,
                    offset=0,
                    content_chunk="\n".join(meta_parts),
                )

        return tuple(private_note_ids), StreamingFileTextGuard(file_paths), meta_guard

    def hydrate_note_content(self, record: WorkNoteRecord) -> WorkNoteRecord:
        """如磁盘文件存在且通过沙盒与校验摘要检查，则返回填充 content 的新 WorkNoteRecord；任何失败均清空正文。"""
        if self._notes_root is None or record.withdrawn_at is not None or not record.relative_path:
            return replace(record, content="")
        try:
            _emp_root, _target, raw_bytes, text = self._read_normalized_text(
                record.employee_id,
                record.relative_path,
            )
            self._verify_disk_matches_record(record, raw_bytes, text)
            return replace(record, content=text)
        except Exception:
            return replace(record, content="")

    async def create_note(
        self,
        owner_employee_id: str,
        *,
        relative_path: str,
        description: str,
        content: str,
        title: str | None = None,
        category: str = "fact",
        tags: Sequence[str] = (),
        visibility: NoteVisibility = "private",
        idempotency_key: str | None = None,
        source_task_id: str | None = None,
        source_message_id: str | None = None,
        note_id: str | None = None,
    ) -> CreateWorkNoteResult:
        """创建工作笔记文件与轻索引记录（事务内 before_commit 原子写盘，失败回滚删盘与空目录）。"""
        norm_path = normalize_relative_path(relative_path)
        cleaned_category = _validate_category(category)
        cleaned_tags = _clean_tags(tags)
        if visibility not in VALID_NOTE_VISIBILITIES:
            raise InvalidInputError("invalid_visibility", "笔记可见性仅允许 private 或 shareable。")
        cleaned_desc = _sanitize_meta_line(description, max_len=_MAX_DESCRIPTION_LENGTH)
        if not cleaned_desc:
            raise InvalidInputError("invalid_description", "请提供非空笔记摘要 description。")
        normalized_content = _normalize_text(content)
        if not normalized_content.strip():
            raise InvalidInputError("empty_note_content", "笔记正文不能为空。")
        raw_bytes, sha256_hex, size_bytes, line_count = _compute_text_stats(normalized_content)
        self._validate_bytes_limit(raw_bytes)

        resolved_title = (
            _sanitize_meta_line(title, max_len=_MAX_TITLE_LENGTH)
            if title is not None and title.strip()
            else _derive_title(normalized_content, norm_path)
        )
        explicit_key = idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None
        if explicit_key is not None:
            key = explicit_key
            # 显式幂等键快路径：若已提交则直接回填正文返回，不再触碰限额与磁盘创建校验。
            try:
                existing = await self._repo.get_by_idempotency_key(
                    owner_employee_id=owner_employee_id,
                    idempotency_key=key,
                )
            except Exception as exc:
                raise map_repository_error(exc) from exc
            if existing is not None:
                return CreateWorkNoteResult(note=self.hydrate_note_content(existing), deduplicated=True)
        else:
            key = f"auto:create:{new_uuid_v4()}"

        if visibility == "shareable":
            await self._assert_no_sealed_artifact_leak(
                owner_employee_id,
                resolved_title,
                cleaned_desc,
                *cleaned_tags,
                normalized_content,
            )

        emp_root, target_path = self._resolve_note_path(owner_employee_id, norm_path)
        wrote_disk = False

        async def _write_before_commit() -> None:
            nonlocal wrote_disk
            if target_path.exists() or target_path.is_symlink():
                raise BusinessConflictError(
                    "note_file_conflict",
                    "目标路径磁盘上已存在文件，拒绝覆盖创建。",
                )
            self._atomic_write_bytes(target_path, raw_bytes, emp_root=emp_root)
            wrote_disk = True

        try:
            result = await self._repo.create_idempotent(
                owner_employee_id=owner_employee_id,
                idempotency_key=key,
                category=cleaned_category,
                relative_path=norm_path,
                title=resolved_title,
                description=cleaned_desc,
                sha256=sha256_hex,
                size_bytes=size_bytes,
                line_count=line_count,
                tags=cleaned_tags,
                visibility=visibility,
                source_task_id=source_task_id,
                source_message_id=source_message_id,
                note_id=note_id,
                max_files_per_employee=self._policy.work_note_max_files_per_employee,
                before_commit=_write_before_commit,
            )
        except BaseException as exc:
            if wrote_disk:
                try:
                    if not target_path.is_symlink():
                        target_path.unlink(missing_ok=True)
                    _cleanup_empty_dirs(target_path.parent, stop_at=emp_root)
                except OSError:
                    logger.warning("回滚清理新建工作笔记文件失败: path=%s", norm_path)
            if isinstance(exc, Exception):
                raise map_repository_error(exc) from exc
            raise

        if result.deduplicated:
            return CreateWorkNoteResult(note=self.hydrate_note_content(result.note), deduplicated=True)
        return CreateWorkNoteResult(note=replace(result.note, content=normalized_content), deduplicated=False)

    async def append_note(
        self,
        owner_employee_id: str,
        *,
        content: str,
        category: str = "fact",
        tags: Sequence[str] = (),
        visibility: NoteVisibility = "private",
        idempotency_key: str | None = None,
        source_task_id: str | None = None,
        source_message_id: str | None = None,
        relative_path: str | None = None,
        description: str | None = None,
        title: str | None = None,
    ) -> CreateWorkNoteResult:
        """兼容快捷封装：缺省自动生成 notes/{safe_cat}/{nid[:8]}.md 与首行摘要并委托 create_note。"""
        cleaned_category = _validate_category(category)
        normalized_content = _normalize_text(content)
        if not normalized_content.strip():
            raise InvalidInputError("empty_note_content", "笔记正文不能为空。")
        nid = new_uuid_v4()
        safe_cat = _SAFE_CATEGORY_RE.sub("", cleaned_category.lower()) or "other"
        resolved_path = (
            relative_path
            if relative_path is not None and relative_path.strip()
            else f"notes/{safe_cat}/{nid[:8]}.md"
        )
        resolved_desc = (
            description
            if description is not None and description.strip()
            else _derive_description(normalized_content)
        )
        key = (
            idempotency_key.strip()
            if idempotency_key and idempotency_key.strip()
            else f"auto:append:{new_uuid_v4()}"
        )
        return await self.create_note(
            owner_employee_id,
            relative_path=resolved_path,
            description=resolved_desc,
            content=normalized_content,
            title=title,
            category=cleaned_category,
            tags=tags,
            visibility=visibility,
            idempotency_key=key,
            source_task_id=source_task_id,
            source_message_id=source_message_id,
            note_id=nid,
        )

    async def list_notes(
        self,
        owner_employee_id: str,
        *,
        dir_prefix: str | None = None,
        visibility: NoteVisibility | None = None,
        category: str | None = None,
        query: str | None = None,
        tags: Sequence[str] | None = None,
        since_utc: datetime | None = None,
        until_utc: datetime | None = None,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        """轻索引列表（不读磁盘正文）。"""
        norm_prefix = normalize_dir_prefix(dir_prefix)
        safe_limit = max(1, min(int(limit), 200))
        required_tags = {t.strip() for t in (tags or ()) if t and t.strip()}
        fetch_limit = min(200, max(safe_limit, safe_limit * 4)) if required_tags else safe_limit
        try:
            rows = await self._repo.list_for_owner(
                owner_employee_id=owner_employee_id,
                visibility=visibility,
                category=category,
                dir_prefix=norm_prefix,
                query=query,
                since_utc=since_utc,
                until_utc=until_utc,
                limit=fetch_limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if required_tags:
            rows = [row for row in rows if required_tags.issubset(set(row.tags))]
        return rows[:safe_limit]

    async def list_public_notes(
        self,
        *,
        query: str | None = None,
        owner_name: str | None = None,
        owner_employee_id: str | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        limit: int = 30,
    ) -> list[WorkNoteRecord]:
        """全公司公开工作笔记轻索引检索（仅 visibility='shareable' AND withdrawn_at IS NULL）。"""
        norm_prefix = normalize_dir_prefix(dir_prefix)
        try:
            return await self._repo.list_public(
                query=query,
                owner_name=owner_name,
                owner_employee_id=owner_employee_id,
                category=category,
                dir_prefix=norm_prefix,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def read_note(
        self,
        reader_employee_id: str,
        *,
        note_id: str | None = None,
        relative_path: str | None = None,
        start_line: int = 1,
        end_line: int | None = None,
        shareable_only: bool = False,
        owner_only: bool = False,
    ) -> WorkNoteSlice:
        """按行号切片安全读取本人或公开笔记（shareable_only/owner_only 在读盘前硬校验）。"""
        has_id = note_id is not None and bool(note_id.strip())
        has_path = relative_path is not None and bool(relative_path.strip())
        if has_id == has_path:
            raise InvalidInputError("invalid_target", "note_id 与 relative_path 必须且只能提供其一。")
        try:
            if has_path:
                norm_path = normalize_relative_path(relative_path)  # type: ignore[arg-type]
                record = await self._repo.get_by_path_for_owner(
                    owner_employee_id=reader_employee_id,
                    relative_path=norm_path,
                    include_withdrawn=False,
                )
            elif owner_only:
                record = await self._repo.get_for_owner(
                    owner_employee_id=reader_employee_id,
                    note_id=note_id.strip(),  # type: ignore[union-attr]
                    include_withdrawn=False,
                )
            else:
                record = await self._repo.get_accessible_for_reader(
                    reader_employee_id=reader_employee_id,
                    note_id=note_id.strip(),  # type: ignore[union-attr]
                )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if (
            record is None
            or (owner_only and record.employee_id != reader_employee_id)
            or (shareable_only and record.visibility != "shareable")
        ):
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
        return await self._slice_record_verified(
            record,
            start_line=start_line,
            end_line=end_line,
            require_shareable=shareable_only,
            require_owner_employee_id=reader_employee_id if (has_path or owner_only) else None,
            require_reader_employee_id=None if (has_path or owner_only) else reader_employee_id,
        )

    async def edit_note(
        self,
        owner_employee_id: str,
        *,
        expected_version: int,
        mode: WorkNoteEditMode,
        note_id: str | None = None,
        relative_path: str | None = None,
        start_line: int | None = None,
        end_line: int | None = None,
        new_text: str | None = None,
        old_text: str | None = None,
        title: str | None = None,
        description: str | None = None,
        category: str | None = None,
        tags: Sequence[str] | None = None,
    ) -> WorkNoteRecord:
        """支持 6 种编辑模式的活文档原地编辑（乐观锁 + 全文件防泄 + 盘库失败回滚）。"""
        if mode not in VALID_WORK_NOTE_EDIT_MODES:
            raise InvalidInputError("invalid_edit_mode", f"不支持的编辑模式：{mode}。")
        try:
            existing = await self._resolve_owner_target(
                owner_employee_id,
                note_id=note_id,
                relative_path=relative_path,
                include_withdrawn=True,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if existing.withdrawn_at is not None:
            raise BusinessPolicyError("note_withdrawn", "笔记已撤回，无法继续编辑。")
        if existing.version != expected_version:
            raise BusinessConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")

        new_title: str | None = None
        if title is not None:
            new_title = _sanitize_meta_line(title, max_len=_MAX_TITLE_LENGTH)
        new_desc: str | None = None
        if description is not None:
            new_desc = _sanitize_meta_line(description, max_len=_MAX_DESCRIPTION_LENGTH)
            if not new_desc:
                raise InvalidInputError("invalid_description", "笔记摘要 description 不能为空。")
        new_category = _validate_category(category) if category is not None else None
        new_tags = _clean_tags(tags) if tags is not None else None

        eff_title = new_title if new_title is not None else existing.title
        eff_desc = new_desc if new_desc is not None else existing.description
        eff_tags = new_tags if new_tags is not None else existing.tags

        if mode == "update_meta":
            if new_title is None and new_desc is None and new_category is None and new_tags is None:
                raise InvalidInputError("no_meta_changes", "update_meta 至少需要提供一个待修改的元数据字段。")
            current_text = ""
            if existing.visibility == "shareable":
                try:
                    _emp_root, _target, _old_bytes, current_text, _latest = await self._read_verified_text_for_record(
                        existing,
                        require_owner_employee_id=owner_employee_id,
                        require_shareable=True,
                    )
                except ResourceNotFoundError as exc:
                    if exc.code != "note_file_missing":
                        raise
                    current_text = ""
                await self._assert_no_sealed_artifact_leak(
                    owner_employee_id,
                    eff_title,
                    eff_desc,
                    *eff_tags,
                    current_text,
                )
            try:
                updated = await self._repo.update_content_and_meta(
                    owner_employee_id=owner_employee_id,
                    note_id=existing.note_id,
                    expected_version=expected_version,
                    title=new_title,
                    description=new_desc,
                    category=new_category,
                    tags=new_tags,
                )
            except Exception as exc:
                raise map_repository_error(exc) from exc
            return self.hydrate_note_content(updated)

        emp_root, target_path, old_bytes, current_text, _latest = await self._read_verified_text_for_record(
            existing,
            require_owner_employee_id=owner_employee_id,
        )
        lines = _split_lines(current_text)
        total = len(lines)

        if mode == "replace_snippet":
            if old_text is None or old_text == "" or new_text is None:
                raise InvalidInputError("invalid_edit_args", "replace_snippet 必须提供非空 old_text 与 new_text。")
            norm_old = _normalize_text(old_text)
            norm_new = _normalize_text(new_text)
            match_count = _count_overlapping_occurrences(current_text, norm_old)
            if match_count != 1:
                raise InvalidInputError(
                    "snippet_match_error",
                    f"待替换片段必须精确唯一命中 1 次，实际命中 {match_count} 次。",
                )
            updated_text = current_text.replace(norm_old, norm_new, 1)
        elif mode == "replace_lines":
            if start_line is None or end_line is None or new_text is None:
                raise InvalidInputError("invalid_edit_args", "replace_lines 必须提供 start_line、end_line 与 new_text。")
            if total == 0 or start_line < 1 or end_line < start_line or end_line > total:
                raise InvalidInputError("line_out_of_range", f"行号范围越界（总行数 {total}）。")
            replacement = _split_lines(_normalize_text(new_text))
            updated_text = "\n".join(lines[: start_line - 1] + replacement + lines[end_line:])
        elif mode == "insert_before":
            if start_line is None or new_text is None:
                raise InvalidInputError("invalid_edit_args", "insert_before 必须提供 start_line 与 new_text。")
            if (total == 0 and start_line != 1) or (total > 0 and (start_line < 1 or start_line > total)):
                raise InvalidInputError("line_out_of_range", f"插入行号越界（总行数 {total}）。")
            inserted = _split_lines(_normalize_text(new_text))
            updated_text = "\n".join(lines[: start_line - 1] + inserted + lines[start_line - 1 :])
        elif mode == "insert_after":
            if start_line is None or new_text is None:
                raise InvalidInputError("invalid_edit_args", "insert_after 必须提供 start_line 与 new_text。")
            if (total == 0 and start_line != 0) or (total > 0 and (start_line < 1 or start_line > total)):
                raise InvalidInputError("line_out_of_range", f"插入行号越界（总行数 {total}）。")
            inserted = _split_lines(_normalize_text(new_text))
            updated_text = "\n".join(lines[:start_line] + inserted + lines[start_line:])
        else:  # delete_lines
            if start_line is None or end_line is None:
                raise InvalidInputError("invalid_edit_args", "delete_lines 必须提供 start_line 与 end_line。")
            if total == 0 or start_line < 1 or end_line < start_line or end_line > total:
                raise InvalidInputError("line_out_of_range", f"删除行号范围越界（总行数 {total}）。")
            updated_text = "\n".join(lines[: start_line - 1] + lines[end_line:])

        new_bytes, new_sha256, new_size, new_line_count = _compute_text_stats(updated_text)
        self._validate_bytes_limit(new_bytes)
        if existing.visibility == "shareable":
            await self._assert_no_sealed_artifact_leak(
                owner_employee_id,
                eff_title,
                eff_desc,
                *eff_tags,
                updated_text,
            )

        wrote_disk = False

        async def _overwrite_before_commit() -> None:
            nonlocal wrote_disk
            self._atomic_write_bytes(target_path, new_bytes, emp_root=emp_root)
            wrote_disk = True

        try:
            updated = await self._repo.update_content_and_meta(
                owner_employee_id=owner_employee_id,
                note_id=existing.note_id,
                expected_version=expected_version,
                title=new_title,
                description=new_desc,
                category=new_category,
                tags=new_tags,
                sha256=new_sha256,
                size_bytes=new_size,
                line_count=new_line_count,
                before_commit=_overwrite_before_commit,
            )
        except BaseException as exc:
            if wrote_disk:
                try:
                    self._atomic_write_bytes(target_path, old_bytes, emp_root=emp_root)
                except OSError:
                    logger.warning("回滚恢复工作笔记原内容失败: note_id=%s", existing.note_id)
            if isinstance(exc, Exception):
                raise map_repository_error(exc) from exc
            raise
        return replace(updated, content=updated_text)

    async def move_note(
        self,
        owner_employee_id: str,
        *,
        expected_version: int,
        new_relative_path: str,
        note_id: str | None = None,
        relative_path: str | None = None,
    ) -> WorkNoteRecord:
        """移动或重命名工作笔记（note_id 保持不变，盘库失败自动移回）。"""
        new_path = normalize_relative_path(new_relative_path)
        try:
            existing = await self._resolve_owner_target(
                owner_employee_id,
                note_id=note_id,
                relative_path=relative_path,
                include_withdrawn=True,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if existing.withdrawn_at is not None:
            raise BusinessPolicyError("note_withdrawn", "笔记已撤回，无法移动。")
        if existing.version != expected_version:
            raise BusinessConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
        if existing.relative_path == new_path:
            return existing

        emp_root, src_path = self._resolve_note_path(owner_employee_id, existing.relative_path)
        _emp_root2, dst_path = self._resolve_note_path(owner_employee_id, new_path)
        if not src_path.is_file() or src_path.is_symlink():
            raise ResourceNotFoundError("note_file_missing", "源工作笔记文件不存在或不可移动。")

        moved_disk = False

        async def _move_before_commit() -> None:
            nonlocal moved_disk
            if dst_path.exists() or dst_path.is_symlink():
                raise BusinessConflictError("note_file_conflict", "目标路径磁盘上已存在文件，拒绝覆盖移动。")
            self._ensure_parent_dirs_safe(dst_path, emp_root=emp_root)
            os.replace(src_path, dst_path)
            moved_disk = True

        try:
            updated = await self._repo.move_path(
                owner_employee_id=owner_employee_id,
                note_id=existing.note_id,
                expected_version=expected_version,
                new_relative_path=new_path,
                before_commit=_move_before_commit,
            )
        except BaseException as exc:
            if moved_disk:
                try:
                    self._ensure_parent_dirs_safe(src_path, emp_root=emp_root)
                    if dst_path.exists() and not src_path.exists():
                        os.replace(dst_path, src_path)
                    _cleanup_empty_dirs(dst_path.parent, stop_at=emp_root)
                except OSError:
                    logger.warning("回滚移回工作笔记文件失败: note_id=%s", existing.note_id)
            if isinstance(exc, Exception):
                raise map_repository_error(exc) from exc
            raise

        _cleanup_empty_dirs(src_path.parent, stop_at=emp_root)
        return updated

    async def update_visibility(
        self,
        owner_employee_id: str,
        *,
        visibility: NoteVisibility,
        expected_version: int | None = None,
        note_id: str | None = None,
        relative_path: str | None = None,
    ) -> WorkNoteRecord:
        if visibility not in VALID_NOTE_VISIBILITIES:
            raise InvalidInputError("invalid_visibility", "笔记可见性仅允许 private 或 shareable。")
        try:
            existing = await self._resolve_owner_target(
                owner_employee_id,
                note_id=note_id,
                relative_path=relative_path,
                include_withdrawn=True,
            )
            if existing.withdrawn_at is not None:
                raise BusinessPolicyError("note_withdrawn", "笔记已撤回，禁止切换可见性。")
            if visibility == "shareable":
                _emp_root, _target, _raw, full_text, _latest = await self._read_verified_text_for_record(
                    existing,
                    require_owner_employee_id=owner_employee_id,
                )
                await self._assert_no_sealed_artifact_leak(
                    owner_employee_id,
                    existing.title,
                    existing.description,
                    *existing.tags,
                    full_text,
                )
            resolved_version = expected_version if expected_version is not None else existing.version
            return await self._repo.update_visibility(
                owner_employee_id=owner_employee_id,
                note_id=existing.note_id,
                visibility=visibility,
                expected_version=resolved_version,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def delete_note(
        self,
        owner_employee_id: str,
        *,
        expected_version: int | None = None,
        note_id: str | None = None,
        relative_path: str | None = None,
    ) -> WithdrawResult:
        """逻辑撤回墓碑（事务持锁内安全删盘并支持提交失败恢复）与提交后清理空子目录。"""
        try:
            has_id = note_id is not None and bool(note_id.strip())
            existing = await self._resolve_owner_target(
                owner_employee_id,
                note_id=note_id,
                relative_path=relative_path,
                include_withdrawn=has_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

        if existing.withdrawn_at is not None:
            return WithdrawResult(
                record_id=existing.note_id,
                withdrawn_at=existing.withdrawn_at,
                version=existing.version,
                no_change=True,
            )

        resolved_version = expected_version if expected_version is not None else existing.version
        is_symlink = False
        emp_root: Path | None = None
        target_path: Path | None = None
        backup_bytes: bytes | None = None
        unlinked_disk = False

        async def _delete_before_commit() -> None:
            nonlocal is_symlink, emp_root, target_path, backup_bytes, unlinked_disk
            if self._notes_root is None:
                return
            is_symlink, emp_root, target_path = self._inspect_delete_target(
                owner_employee_id,
                existing.relative_path,
            )
            if is_symlink:
                logger.warning("跳过删除符号链接工作笔记: note_id=%s", existing.note_id)
                return
            if not target_path.exists():
                return
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            try:
                fd = os.open(str(target_path), flags)
            except FileNotFoundError:
                return
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    is_symlink = True
                    logger.warning("跳过删除符号链接工作笔记: note_id=%s", existing.note_id)
                    return
                raise ServiceError(
                    "note_file_delete_failed",
                    "删除工作笔记磁盘文件失败，本次删除已回滚，请稍后重试。",
                    status_code=500,
                ) from None
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode):
                    raise ServiceError(
                        "note_file_delete_failed",
                        "删除工作笔记磁盘文件失败，本次删除已回滚，请稍后重试。",
                        status_code=500,
                    )
                chunks: list[bytes] = []
                while True:
                    chunk = os.read(fd, 65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                backup_bytes = b"".join(chunks)
            except ServiceError:
                raise
            except OSError:
                raise ServiceError(
                    "note_file_delete_failed",
                    "删除工作笔记磁盘文件失败，本次删除已回滚，请稍后重试。",
                    status_code=500,
                ) from None
            finally:
                os.close(fd)
            try:
                target_path.unlink()
                unlinked_disk = True
            except FileNotFoundError:
                backup_bytes = None
                return
            except OSError:
                raise ServiceError(
                    "note_file_delete_failed",
                    "删除工作笔记磁盘文件失败，本次删除已回滚，请稍后重试。",
                    status_code=500,
                ) from None

        try:
            result = await self._repo.withdraw(
                owner_employee_id=owner_employee_id,
                note_id=existing.note_id,
                expected_version=resolved_version,
                before_commit=_delete_before_commit if self._notes_root is not None else None,
            )
        except BaseException as exc:
            if unlinked_disk and backup_bytes is not None and emp_root is not None and target_path is not None:
                try:
                    self._atomic_write_bytes(target_path, backup_bytes, emp_root=emp_root)
                except Exception:
                    logger.warning("回滚恢复被删除工作笔记磁盘文件失败: note_id=%s", existing.note_id)
            if isinstance(exc, Exception):
                raise map_repository_error(exc) from exc
            raise

        if (
            not result.no_change
            and not is_symlink
            and emp_root is not None
            and target_path is not None
        ):
            try:
                _cleanup_empty_dirs(target_path.parent, stop_at=emp_root)
            except OSError:
                logger.warning("清理已撤回工作笔记空目录失败: note_id=%s", existing.note_id)
        return result

    async def withdraw_note(
        self,
        owner_employee_id: str,
        *,
        note_id: str,
        expected_version: int | None = None,
    ) -> WithdrawResult:
        """delete_note 的兼容别名。"""
        return await self.delete_note(
            owner_employee_id,
            note_id=note_id,
            expected_version=expected_version,
        )

    async def search_notes(
        self,
        reader_employee_id: str,
        *,
        query: str,
        scope: Literal["mine", "company_public"] = "mine",
        dir_prefix: str | None = None,
        category: str | None = None,
        owner_name: str | None = None,
        limit: int = 20,
    ) -> list[WorkNoteSearchHit]:
        """全量分批扫描元数据与盘上正文行，返回命中行号与精简上下文片段（跳过校验未通过/异常/符号链接文件）。"""
        cleaned_query = query.strip()
        if not cleaned_query:
            raise InvalidInputError("empty_query", "搜索关键词不能为空。")
        if scope not in {"mine", "company_public"}:
            raise InvalidInputError("invalid_scope", "搜索范围仅允许 mine 或 company_public。")
        norm_prefix = normalize_dir_prefix(dir_prefix)
        safe_limit = max(1, min(int(limit), 100))
        batch_size = 100
        before_updated_at: datetime | None = None
        before_note_id: str | None = None

        needle = cleaned_query.lower()
        hits: list[WorkNoteSearchHit] = []
        tier0_count = 0

        while True:
            try:
                if scope == "mine":
                    candidates = await self._repo.list_for_owner(
                        owner_employee_id=reader_employee_id,
                        dir_prefix=norm_prefix,
                        category=category,
                        before_updated_at=before_updated_at,
                        before_note_id=before_note_id,
                        limit=batch_size,
                    )
                else:
                    candidates = await self._repo.list_public(
                        owner_name=owner_name,
                        dir_prefix=norm_prefix,
                        category=category,
                        before_updated_at=before_updated_at,
                        before_note_id=before_note_id,
                        limit=batch_size,
                    )
            except Exception as exc:
                raise map_repository_error(exc) from exc

            if not candidates:
                break

            for note in candidates:
                meta_blob = "\n".join(
                    (note.relative_path, note.title, note.description, " ".join(note.tags))
                ).lower()
                matched_in_meta = needle in meta_blob
                line_matches: list[tuple[int, str]] = []
                resolved_note = note
                if self._notes_root is not None:
                    try:
                        _emp_root, _target, _raw, full_text, resolved_note = (
                            await self._read_verified_text_for_record(
                                note,
                                require_shareable=(scope == "company_public"),
                                require_owner_employee_id=(
                                    reader_employee_id if scope == "mine" else None
                                ),
                            )
                        )
                    except (BusinessConflictError, ResourceNotFoundError, InvalidInputError) as exc:
                        logger.warning(
                            "搜索工作笔记时跳过校验未通过文件: note_id=%s code=%s",
                            note.note_id,
                            exc.code,
                        )
                        continue
                    for lineno, line_text in enumerate(_split_lines(full_text), 1):
                        if needle in line_text.lower():
                            line_matches.append((lineno, _make_match_snippet(line_text, needle)))
                            if len(line_matches) >= _MAX_SEARCH_HITS_PER_FILE:
                                break
                if matched_in_meta or line_matches:
                    hits.append(
                        WorkNoteSearchHit(
                            note=resolved_note,
                            matches=tuple(line_matches),
                            matched_in_meta=matched_in_meta,
                        )
                    )
                    if matched_in_meta and line_matches:
                        tier0_count += 1
                        if tier0_count >= safe_limit:
                            break

            if tier0_count >= safe_limit or len(candidates) < batch_size:
                break
            last = candidates[-1]
            before_updated_at = last.updated_at
            before_note_id = last.note_id

        hits.sort(
            key=lambda h: (
                0 if (h.matched_in_meta and h.matches) else (1 if h.matched_in_meta else 2)
            )
        )
        return hits[:safe_limit]

    async def get_accessible_note(
        self,
        reader_employee_id: str,
        *,
        note_id: str,
    ) -> WorkNoteRecord:
        """实时鉴权读取单条笔记并从磁盘强校验填充正文。"""
        try:
            record = await self._repo.get_accessible_for_reader(
                reader_employee_id=reader_employee_id,
                note_id=note_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if record is None:
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或无权限访问。")
        if self._notes_root is None:
            return record
        _emp_root, _target, _raw, full_text, latest = await self._read_verified_text_for_record(
            record,
            require_reader_employee_id=reader_employee_id,
        )
        return replace(latest, content=full_text)

    async def list_notes_for_background(
        self,
        employee_id: str,
        *,
        query: str | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        max_updated_at: datetime | None = None,
        include_withdrawn: bool = False,
        include_content_excerpt: bool = False,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        """后台/冻结分身只读：查询目标员工全量 private+shareable 笔记（按需读盘强校验填充正文）。"""
        norm_prefix = normalize_dir_prefix(dir_prefix)
        try:
            rows = await self._repo.list_for_employee_background(
                employee_id=employee_id,
                query=query,
                category=category,
                dir_prefix=norm_prefix,
                since=since,
                until=until,
                max_updated_at=max_updated_at,
                include_withdrawn=include_withdrawn,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if include_content_excerpt and self._notes_root is not None:
            verified_rows: list[WorkNoteRecord] = []
            for r in rows:
                if r.withdrawn_at is not None:
                    verified_rows.append(r)
                    continue
                try:
                    _emp_root, _target, _raw, text, latest = await self._read_verified_text_for_record(
                        r,
                        require_owner_employee_id=employee_id,
                        cutoff_at=max_updated_at,
                    )
                    verified_rows.append(replace(latest, content=text))
                except (BusinessConflictError, ResourceNotFoundError, InvalidInputError) as exc:
                    logger.warning(
                        "后台读取工作笔记正文校验未通过，已跳过: note_id=%s code=%s",
                        r.note_id,
                        exc.code,
                    )
            return verified_rows
        return rows

    async def inspect_note_for_background(
        self,
        employee_id: str,
        *,
        note_id: str,
        start_line: int = 1,
        end_line: int | None = None,
        cutoff_at: datetime | None = None,
    ) -> WorkNoteSlice:
        """后台/冻结分身按行号读取单份未撤回且创建与更新时间均不晚于 cutoff_at 的工作笔记。"""
        try:
            record = await self._repo.get_for_owner(
                owner_employee_id=employee_id,
                note_id=note_id,
                include_withdrawn=False,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if record is None:
            raise ResourceNotFoundError("note_not_found", "笔记不存在、已撤回或不属于目标员工。")
        if cutoff_at is not None:
            safe_cutoff = ensure_utc_datetime(cutoff_at)
            rec_created = ensure_utc_datetime(record.created_at)
            rec_updated = ensure_utc_datetime(record.updated_at)
            if safe_cutoff is not None and (
                (rec_created is not None and rec_created > safe_cutoff)
                or (rec_updated is not None and rec_updated > safe_cutoff)
            ):
                raise ResourceNotFoundError(
                    "note_not_found",
                    "笔记晚于冻结时间边界或已在冻结后变更，不可读取。",
                )
        return await self._slice_record_verified(
            record,
            start_line=start_line,
            end_line=end_line,
            require_owner_employee_id=employee_id,
            cutoff_at=cutoff_at,
        )

    async def get_notes_by_ids_for_background(self, note_ids: Sequence[str]) -> dict[str, WorkNoteRecord]:
        """后台全域只读：按笔记 ID 批量查询并回填未撤回正文（供因果边防抄核验）。"""
        try:
            records = await self._repo.list_by_ids_for_background(note_ids)
        except Exception as exc:
            raise map_repository_error(exc) from exc
        return {
            nid: (self.hydrate_note_content(rec) if rec.withdrawn_at is None else rec)
            for nid, rec in records.items()
        }

    async def correct_note(
        self,
        owner_employee_id: str,
        *,
        target_note_id: str,
        expected_version: int | None,
        corrected_content: str,
        idempotency_key: str | None = None,
        visibility: NoteVisibility | None = None,
        category: str | None = None,
        tags: Sequence[str] | None = None,
        source_task_id: str | None = None,
        source_message_id: str | None = None,
    ) -> CorrectWorkNoteResult:
        """活文档原地覆写正文并递增 version（保留 note_id 与 relative_path，兼容旧纠偏返回契约）。"""
        _ = (idempotency_key, source_task_id, source_message_id)
        normalized_content = _normalize_text(corrected_content)
        if not normalized_content.strip():
            raise InvalidInputError("empty_note_content", "纠偏正文不能为空。")
        if visibility is not None and visibility not in VALID_NOTE_VISIBILITIES:
            raise InvalidInputError("invalid_visibility", "笔记可见性仅允许 private 或 shareable。")
        new_category = _validate_category(category) if category is not None else None
        new_tags = _clean_tags(tags) if tags is not None else None

        try:
            existing = await self._repo.get_for_owner(
                owner_employee_id=owner_employee_id,
                note_id=target_note_id,
                include_withdrawn=True,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if existing is None:
            raise ResourceNotFoundError("note_not_found", "笔记不存在或无权限操作。")
        if existing.withdrawn_at is not None:
            raise BusinessPolicyError("note_withdrawn", "目标笔记已撤回，无法继续纠偏。")
        resolved_version = expected_version if expected_version is not None else existing.version
        if existing.version != resolved_version:
            raise BusinessConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")

        new_bytes, new_sha256, new_size, new_line_count = _compute_text_stats(normalized_content)
        self._validate_bytes_limit(new_bytes)
        effective_visibility = visibility if visibility is not None else existing.visibility
        if effective_visibility == "shareable":
            eff_tags = new_tags if new_tags is not None else existing.tags
            await self._assert_no_sealed_artifact_leak(
                owner_employee_id,
                existing.title,
                existing.description,
                *eff_tags,
                normalized_content,
            )

        emp_root, target_path = self._resolve_note_path(owner_employee_id, existing.relative_path)
        old_bytes: bytes | None = None
        old_text = ""
        if target_path.exists() or target_path.is_symlink():
            _emp_root2, _target2, old_bytes, old_text, _latest = await self._read_verified_text_for_record(
                existing,
                require_owner_employee_id=owner_employee_id,
            )
        previous_snapshot = replace(existing, content=old_text)
        wrote_disk = False

        async def _overwrite_before_commit() -> None:
            nonlocal wrote_disk
            self._atomic_write_bytes(target_path, new_bytes, emp_root=emp_root)
            wrote_disk = True

        try:
            updated = await self._repo.update_content_and_meta(
                owner_employee_id=owner_employee_id,
                note_id=existing.note_id,
                expected_version=resolved_version,
                visibility=visibility,
                category=new_category,
                tags=new_tags,
                sha256=new_sha256,
                size_bytes=new_size,
                line_count=new_line_count,
                before_commit=_overwrite_before_commit,
            )
        except BaseException as exc:
            if wrote_disk:
                try:
                    if old_bytes is not None:
                        self._atomic_write_bytes(target_path, old_bytes, emp_root=emp_root)
                    else:
                        if not target_path.is_symlink():
                            target_path.unlink(missing_ok=True)
                        _cleanup_empty_dirs(target_path.parent, stop_at=emp_root)
                except OSError:
                    logger.warning("回滚恢复纠偏前工作笔记失败: note_id=%s", existing.note_id)
            if isinstance(exc, Exception):
                raise map_repository_error(exc) from exc
            raise

        return CorrectWorkNoteResult(
            previous_note=previous_snapshot,
            new_note=replace(updated, content=normalized_content),
        )
