"""原件上传自动经 artisan_conch（Router）转标准可读 PDF 渲染件管线服务。"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import threading
from collections import OrderedDict
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_core.core.file.pdf import PDFDocument, PDFOpenError

from app.config.mcp_conch import McpConchSettings
from app.infrastructure.mcp_conch import ConchCallResult, ConchOutputFileInfo, McpConchClient
from app.model import ArtifactRecord, ArtifactRenderStatus
from app.repository.artifact import ArtifactRepository
from app.service.artifact import ArtifactService
from app.service.errors import BusinessConflictError, ServiceUnavailableError

logger = logging.getLogger(__name__)

_INGEST_CALLER_APP = "wisp-ingest"
_SAFE_ERROR_CODE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}\Z")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")
_MAX_TRACKED_DELETED_IDS = 10_000
_DEFAULT_POLL_INTERVAL_SECONDS = 0.25
_MAX_POLL_INTERVAL_SECONDS = 5.0
_DEFAULT_MAX_CONTINUATION_ROUNDS = 40


def _sanitize_inline_text(raw: str | None, *, fallback: str, max_len: int) -> str:
    if not isinstance(raw, str):
        return fallback
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw).strip()
    if not cleaned:
        return fallback
    return cleaned[:max_len]


def _sanitize_error_code(raw: Any, *, fallback: str = "render_failed") -> str:
    if not isinstance(raw, str):
        return fallback
    cleaned = raw.strip().lower()
    if _SAFE_ERROR_CODE_RE.fullmatch(cleaned):
        return cleaned
    return fallback


def _truncate_opt_str(raw: str | None, *, max_len: int) -> str | None:
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    return cleaned[:max_len]


def _build_conversion_request(filename: str, mime_type: str) -> str:
    safe_name = _sanitize_inline_text(filename, fallback="document.bin", max_len=160)
    safe_mime = _sanitize_inline_text(mime_type, fallback="application/octet-stream", max_len=100)
    return (
        f"请将附件「{safe_name}」（MIME: {safe_mime}）转换为多模态大模型（MLLM）可直接视觉识别的标准可读格式"
        "（优先输出标准 PDF 文档，尽量完整保留原文、排版、表格与图文信息）。"
    )


def _is_likely_pdf_output(out: ConchOutputFileInfo) -> bool:
    if (out.kind or "").strip().lower() == "converted_pdf":
        return True
    base_mime = (out.mime_type or "").split(";", 1)[0].strip().lower()
    if base_mime == "application/pdf":
        return True
    return Path(out.filename or "").suffix.lower() == ".pdf"


def _inspect_pdf_page_count(pdf_bytes: bytes) -> int:
    """在独立线程中校验 PDF 结构合法性并读取总页数（复用 agent-core 进程锁）。"""
    with PDFDocument(pdf_bytes) as doc:
        return int(doc.page_count)


@dataclass(frozen=True)
class _WorkerOutcome:
    record: ArtifactRecord | None
    continuation_id: str | None = None
    staged_file_id: str | None = None


class ArtifactRenderService:
    """管理原件上传自动转换至标准 PDF 的短同步等待、受控后台续接与并发删除竞态保护。"""

    def __init__(
        self,
        artifact_repo: ArtifactRepository,
        artifact_service: ArtifactService,
        mcp_client: McpConchClient | None,
        mcp_settings: McpConchSettings,
        *,
        max_rendered_bytes: int | None = None,
        continuation_poll_interval_seconds: float = _DEFAULT_POLL_INTERVAL_SECONDS,
        continuation_max_rounds: int = _DEFAULT_MAX_CONTINUATION_ROUNDS,
    ) -> None:
        self._repo = artifact_repo
        self._artifact_service = artifact_service
        self._mcp_client = mcp_client
        self._mcp_settings = mcp_settings
        resolved_max_bytes = (
            int(max_rendered_bytes)
            if max_rendered_bytes is not None
            else int(getattr(artifact_service, "max_upload_bytes", 20 * 1024 * 1024))
        )
        if resolved_max_bytes <= 0:
            raise ValueError("max_rendered_bytes 必须为正整数。")
        self._max_rendered_bytes = resolved_max_bytes
        self._continuation_poll_interval_seconds = max(0.0, float(continuation_poll_interval_seconds))
        self._continuation_max_rounds = max(1, int(continuation_max_rounds))

        self._deleted_ids_lock = threading.Lock()
        self._deleted_artifact_ids: OrderedDict[str, None] = OrderedDict()
        self._active_tasks_by_artifact: dict[str, set[asyncio.Task[Any]]] = {}
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._inflight_writes: dict[str, set[asyncio.Future[Any]]] = {}
        self._inflight_write_meta: dict[asyncio.Future[Any], tuple[str, str]] = {}
        self._orphan_cleanup_tasks: set[asyncio.Task[Any]] = set()
        self._orphan_cleanup_by_artifact: dict[str, set[asyncio.Task[Any]]] = {}
        self._closed = False

    def _is_deleted(self, artifact_id: str) -> bool:
        with self._deleted_ids_lock:
            return artifact_id in self._deleted_artifact_ids

    def _is_artifact_deleted_anywhere(self, artifact_id: str) -> bool:
        if self._is_deleted(artifact_id):
            return True
        checker = getattr(self._artifact_service, "is_artifact_deleted_in_memory", None)
        return bool(checker(artifact_id)) if callable(checker) else False

    def _is_deleted_or_closed(self, artifact_id: str) -> bool:
        return self._closed or self._is_artifact_deleted_anywhere(artifact_id)

    def _mark_deleted_in_memory(self, artifact_id: str) -> None:
        with self._deleted_ids_lock:
            self._deleted_artifact_ids[artifact_id] = None
            self._deleted_artifact_ids.move_to_end(artifact_id)
            while len(self._deleted_artifact_ids) > _MAX_TRACKED_DELETED_IDS:
                self._deleted_artifact_ids.popitem(last=False)

    def _track_artifact_task(self, artifact_id: str, task: asyncio.Task[Any]) -> None:
        bucket = self._active_tasks_by_artifact.setdefault(artifact_id, set())
        bucket.add(task)

        def _cleanup_ref(done_task: asyncio.Task[Any]) -> None:
            current_bucket = self._active_tasks_by_artifact.get(artifact_id)
            if current_bucket is not None:
                current_bucket.discard(done_task)
                if not current_bucket:
                    self._active_tasks_by_artifact.pop(artifact_id, None)

        task.add_done_callback(_cleanup_ref)

    def _track_background_task(self, artifact_id: str, task: asyncio.Task[Any]) -> None:
        self._background_tasks.add(task)
        self._track_artifact_task(artifact_id, task)

        def _cleanup_bg(done_task: asyncio.Task[Any]) -> None:
            self._background_tasks.discard(done_task)
            if not done_task.cancelled():
                exc = done_task.exception()
                if exc is not None:
                    logger.warning(
                        "artifact_render_background_task_error artifact_id=%s error_type=%s",
                        artifact_id,
                        type(exc).__name__,
                    )

        task.add_done_callback(_cleanup_bg)

    def _track_inflight_write(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        future: asyncio.Future[Any],
    ) -> None:
        bucket = self._inflight_writes.setdefault(artifact_id, set())
        bucket.add(future)
        self._inflight_write_meta[future] = (owner_employee_id, artifact_id)

        def _cleanup_write_ref(done_future: asyncio.Future[Any]) -> None:
            current_bucket = self._inflight_writes.get(artifact_id)
            if current_bucket is not None:
                current_bucket.discard(done_future)
                if not current_bucket:
                    self._inflight_writes.pop(artifact_id, None)
            self._inflight_write_meta.pop(done_future, None)
            if not done_future.cancelled():
                with suppress(Exception):
                    done_future.exception()

        future.add_done_callback(_cleanup_write_ref)

    def _track_orphan_cleanup_task(self, artifact_id: str, task: asyncio.Task[Any]) -> None:
        self._orphan_cleanup_tasks.add(task)
        bucket = self._orphan_cleanup_by_artifact.setdefault(artifact_id, set())
        bucket.add(task)

        def _cleanup_orphan_ref(done_task: asyncio.Task[Any]) -> None:
            self._orphan_cleanup_tasks.discard(done_task)
            current_bucket = self._orphan_cleanup_by_artifact.get(artifact_id)
            if current_bucket is not None:
                current_bucket.discard(done_task)
                if not current_bucket:
                    self._orphan_cleanup_by_artifact.pop(artifact_id, None)
            if not done_task.cancelled():
                exc = done_task.exception()
                if exc is not None:
                    logger.warning(
                        "artifact_render_orphan_cleanup_error artifact_id=%s error_type=%s",
                        artifact_id,
                        type(exc).__name__,
                    )

        task.add_done_callback(_cleanup_orphan_ref)

    def _schedule_orphan_write_cleanup(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        write_future: asyncio.Future[Path | None],
        written_path_holder: list[Path],
    ) -> None:
        async def _cleanup_after_write() -> None:
            rendered_path: Path | None = None
            try:
                rendered_path = await asyncio.shield(write_future)
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None and current.cancelling() > 0:
                    raise
            except Exception:
                pass
            uri: str | None = None
            if rendered_path is not None:
                uri = f"file://{rendered_path}"
            elif written_path_holder:
                uri = f"file://{written_path_holder[0]}"
            with suppress(Exception):
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_employee_id,
                    artifact_id=artifact_id,
                    rendered_storage_uri=uri,
                )

        cleanup_task = asyncio.create_task(_cleanup_after_write())
        self._track_orphan_cleanup_task(artifact_id, cleanup_task)

    def _schedule_post_delete_cleanup(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        rendered_storage_uri: str | None,
    ) -> None:
        async def _cleanup_now() -> None:
            with suppress(Exception):
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_employee_id,
                    artifact_id=artifact_id,
                    rendered_storage_uri=rendered_storage_uri,
                )

        cleanup_task = asyncio.create_task(_cleanup_now())
        self._track_orphan_cleanup_task(artifact_id, cleanup_task)

    def cancel_for_artifact(self, artifact_id: str) -> None:
        """同步记录原件已删除并取消其所有在途转换与后台续接任务（绝不取消孤儿补偿清理任务）。"""
        if not isinstance(artifact_id, str) or not artifact_id:
            return
        self._mark_deleted_in_memory(artifact_id)
        marker = getattr(self._artifact_service, "mark_artifact_deleted_in_memory", None)
        if callable(marker):
            marker(artifact_id)
        tasks = list(self._active_tasks_by_artifact.get(artifact_id, ()))
        for task in tasks:
            if not task.done():
                task.cancel()

    async def wait_for_artifact_cleanup(self, artifact_id: str) -> None:
        """非阻塞循环等待指定原件全部在途 OS 写线程及补偿清理任务结束（供并发删除协调使用）。"""
        if not isinstance(artifact_id, str) or not artifact_id:
            return
        while True:
            pending_writes = [
                fut for fut in self._inflight_writes.get(artifact_id, ()) if not fut.done()
            ]
            pending_cleanups = [
                task
                for task in self._orphan_cleanup_by_artifact.get(artifact_id, ())
                if not task.done()
            ]
            if not pending_writes and not pending_cleanups:
                break
            waitables: list[Any] = [asyncio.shield(fut) for fut in pending_writes]
            waitables.extend(asyncio.shield(task) for task in pending_cleanups)
            await asyncio.gather(*waitables, return_exceptions=True)

    async def wait_background_tasks(self) -> None:
        """等待当前所有受控后台转换/续接、在途写线程与孤儿补偿清理任务完成（供测试与优雅停机使用）。"""
        while True:
            pending_bg = [t for t in self._background_tasks if not t.done()]
            pending_cleanups = [t for t in self._orphan_cleanup_tasks if not t.done()]
            pending_writes = [
                fut
                for bucket in self._inflight_writes.values()
                for fut in bucket
                if not fut.done()
            ]
            if not pending_bg and not pending_cleanups and not pending_writes:
                break
            waitables: list[Any] = list(pending_bg)
            waitables.extend(pending_cleanups)
            waitables.extend(asyncio.shield(fut) for fut in pending_writes)
            await asyncio.gather(*waitables, return_exceptions=True)

    async def aclose(self) -> None:
        """取消并排空全部在途与后台转换协程，并等待在途写线程与孤儿清理彻底收敛（必须在关闭 MCP/MySQL 连接池前调用）。"""
        self._closed = True
        inflight_targets: set[tuple[str, str]] = set(self._inflight_write_meta.values())

        all_tasks: set[asyncio.Task[Any]] = set(self._background_tasks)
        for bucket in self._active_tasks_by_artifact.values():
            all_tasks.update(bucket)
        for task in all_tasks:
            if not task.done():
                task.cancel()
        if all_tasks:
            await asyncio.gather(*all_tasks, return_exceptions=True)

        # 取消活跃任务可能触发登记新的孤儿补偿清理任务，继续排空全部在途写线程与清理协程（绝不取消清理协程自身）。
        inflight_targets.update(self._inflight_write_meta.values())
        while True:
            pending_writes = [
                fut
                for bucket in self._inflight_writes.values()
                for fut in bucket
                if not fut.done()
            ]
            pending_cleanups = [t for t in self._orphan_cleanup_tasks if not t.done()]
            if not pending_writes and not pending_cleanups:
                break
            inflight_targets.update(self._inflight_write_meta.values())
            waitables: list[Any] = [asyncio.shield(fut) for fut in pending_writes]
            waitables.extend(pending_cleanups)
            await asyncio.gather(*waitables, return_exceptions=True)

        for owner_emp_id, aid in inflight_targets:
            with suppress(Exception):
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                )

        self._background_tasks.clear()
        self._active_tasks_by_artifact.clear()
        self._inflight_writes.clear()
        self._inflight_write_meta.clear()
        self._orphan_cleanup_tasks.clear()
        self._orphan_cleanup_by_artifact.clear()

    async def _cleanup_staged_file(self, file_id: str | None) -> None:
        if not file_id or self._mcp_client is None or self._closed:
            return
        with suppress(Exception):
            await self._mcp_client.delete_file(file_id)

    async def _safe_update_render_state(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        render_status: ArtifactRenderStatus,
        rendered_storage_uri: str | None = None,
        rendered_mime_type: str | None = None,
        rendered_size_bytes: int | None = None,
        rendered_sha256: str | None = None,
        rendered_page_count: int | None = None,
        render_workflow_id: str | None = None,
        render_gap_id: str | None = None,
        render_error_code: str | None = None,
        mark_rendered_now: bool = False,
    ) -> ArtifactRecord | None:
        try:
            return await self._repo.update_render_state(
                owner_employee_id=owner_employee_id,
                artifact_id=artifact_id,
                render_status=render_status,
                rendered_storage_uri=rendered_storage_uri,
                rendered_mime_type=rendered_mime_type,
                rendered_size_bytes=rendered_size_bytes,
                rendered_sha256=rendered_sha256,
                rendered_page_count=rendered_page_count,
                render_workflow_id=render_workflow_id,
                render_gap_id=render_gap_id,
                render_error_code=render_error_code,
                mark_rendered_now=mark_rendered_now,
            )
        except Exception as exc:
            logger.warning(
                "artifact_render_state_update_failed artifact_id=%s status=%s error_type=%s",
                artifact_id,
                render_status,
                type(exc).__name__,
            )
            return None

    def _compute_poll_delay(self, round_idx: int) -> float:
        base = self._continuation_poll_interval_seconds
        if base <= 0.0:
            return 0.0
        scaled = base * (2 ** min(round_idx, 5))
        return min(scaled, _MAX_POLL_INTERVAL_SECONDS)

    async def _download_and_validate_pdf(
        self,
        *,
        artifact_id: str,
        call_result: ConchCallResult,
    ) -> tuple[bytes | None, int | None, str]:
        assert self._mcp_client is not None
        if not call_result.output_files:
            return None, None, "no_pdf_output"

        max_outputs = max(1, int(self._mcp_settings.max_output_files))
        limited = list(call_result.output_files[:max_outputs])
        preferred = [out for out in limited if _is_likely_pdf_output(out)]
        fallback = [out for out in limited if not _is_likely_pdf_output(out)]
        ordered_candidates = preferred + fallback

        last_error_code = "no_pdf_output"
        for out in ordered_candidates:
            if self._closed or self._is_deleted(artifact_id):
                return None, None, "deleted"
            target = out.download_path or out.file_id
            if not target:
                continue
            try:
                downloaded = await self._mcp_client.download_file(
                    target,
                    max_bytes=self._max_rendered_bytes,
                    fallback_filename=out.filename or "rendered.pdf",
                    fallback_mime=out.mime_type or "application/pdf",
                )
            except ServiceUnavailableError as exc:
                logger.warning(
                    "artifact_render_download_failed artifact_id=%s code=%s",
                    artifact_id,
                    exc.code,
                )
                last_error_code = _sanitize_error_code(exc.code, fallback="download_failed")
                continue
            except Exception as exc:
                logger.warning(
                    "artifact_render_download_error artifact_id=%s error_type=%s",
                    artifact_id,
                    type(exc).__name__,
                )
                last_error_code = "download_failed"
                continue

            pdf_bytes = downloaded.content_bytes
            if not pdf_bytes.startswith(b"%PDF-"):
                if _is_likely_pdf_output(out):
                    last_error_code = "invalid_pdf_output"
                continue

            try:
                page_count = await asyncio.to_thread(_inspect_pdf_page_count, pdf_bytes)
            except (PDFOpenError, ValueError, RuntimeError) as exc:
                logger.warning(
                    "artifact_render_invalid_pdf artifact_id=%s error_type=%s",
                    artifact_id,
                    type(exc).__name__,
                )
                last_error_code = "invalid_pdf_output"
                continue
            except Exception as exc:
                logger.warning(
                    "artifact_render_pdf_inspect_error artifact_id=%s error_type=%s",
                    artifact_id,
                    type(exc).__name__,
                )
                last_error_code = "invalid_pdf_output"
                continue

            if page_count < 1:
                last_error_code = "invalid_pdf_output"
                continue
            return pdf_bytes, page_count, ""

        return None, None, last_error_code

    async def _handle_conch_result(
        self,
        *,
        record: ArtifactRecord,
        call_result: ConchCallResult,
        staged_file_id: str | None,
    ) -> tuple[_WorkerOutcome, bool]:
        """根据 artisan_conch 六态结果落盘、写库并决定是否清理 staged_file_id。"""
        status = call_result.status
        wf_id = _truncate_opt_str(call_result.workflow_id, max_len=128)
        gap_id = _truncate_opt_str(call_result.gap_id, max_len=64)

        if status == "in_progress":
            continuation_id = _truncate_opt_str(
                call_result.continuation_id or call_result.workflow_id,
                max_len=256,
            )
            if continuation_id is None:
                if self._is_deleted(record.artifact_id):
                    return _WorkerOutcome(record=None), True
                failed = await self._safe_update_render_state(
                    owner_employee_id=record.employee_id,
                    artifact_id=record.artifact_id,
                    render_status="failed",
                    render_workflow_id=wf_id,
                    render_gap_id=gap_id,
                    render_error_code="mcp_missing_continuation",
                )
                return _WorkerOutcome(record=failed), True

            if self._is_deleted(record.artifact_id):
                # 远端任务可能仍在运行，严禁删除 staged_file_id；不继续派发后台续接。
                return _WorkerOutcome(record=None), False

            wf_to_store = continuation_id[:128]
            if record.render_status != "pending" or record.render_workflow_id != wf_to_store:
                pending = await self._safe_update_render_state(
                    owner_employee_id=record.employee_id,
                    artifact_id=record.artifact_id,
                    render_status="pending",
                    render_workflow_id=wf_to_store,
                )
                if pending is None or self._is_deleted(record.artifact_id):
                    return _WorkerOutcome(record=None), False
                next_record = pending
            else:
                next_record = record
            return (
                _WorkerOutcome(
                    record=next_record,
                    continuation_id=continuation_id,
                    staged_file_id=staged_file_id,
                ),
                False,
            )

        if status == "unsupported":
            if self._is_deleted(record.artifact_id):
                return _WorkerOutcome(record=None), True
            updated = await self._safe_update_render_state(
                owner_employee_id=record.employee_id,
                artifact_id=record.artifact_id,
                render_status="unsupported",
                render_workflow_id=wf_id,
                render_gap_id=gap_id,
                render_error_code="mcp_unsupported",
            )
            return _WorkerOutcome(record=updated), True

        if status in {"failed", "need_split", "need_clarification"}:
            if status == "need_split":
                error_code = "mcp_need_split"
            elif status == "need_clarification":
                error_code = "mcp_need_clarification"
            else:
                detail_code = (
                    call_result.details.get("error_code")
                    if isinstance(call_result.details, dict)
                    else None
                )
                error_code = _sanitize_error_code(detail_code, fallback="mcp_failed")
            if self._is_deleted(record.artifact_id):
                return _WorkerOutcome(record=None), True
            updated = await self._safe_update_render_state(
                owner_employee_id=record.employee_id,
                artifact_id=record.artifact_id,
                render_status="failed",
                render_workflow_id=wf_id,
                render_gap_id=gap_id,
                render_error_code=error_code,
            )
            return _WorkerOutcome(record=updated), True

        if status == "completed":
            aid = record.artifact_id
            owner_emp_id = record.employee_id
            pdf_bytes, page_count, err_code = await self._download_and_validate_pdf(
                artifact_id=aid,
                call_result=call_result,
            )
            if self._is_deleted_or_closed(aid):
                return _WorkerOutcome(record=None), True
            if pdf_bytes is None or page_count is None:
                failed = await self._safe_update_render_state(
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    render_status="failed",
                    render_workflow_id=wf_id,
                    render_gap_id=gap_id,
                    render_error_code=_sanitize_error_code(err_code, fallback="invalid_pdf_output"),
                )
                return _WorkerOutcome(record=failed), True

            written_path_holder: list[Path] = []

            def _guarded_write() -> Path | None:
                if self._is_deleted_or_closed(aid):
                    return None
                try:
                    written = self._artifact_service.write_rendered_pdf_atomic(
                        owner_employee_id=owner_emp_id,
                        artifact_id=aid,
                        pdf_bytes=pdf_bytes,
                    )
                    written_path_holder.append(written)
                    if self._is_deleted_or_closed(aid):
                        return None
                    return written
                except BusinessConflictError as exc:
                    if exc.code == "artifact_deleted":
                        return None
                    raise
                finally:
                    if self._is_deleted_or_closed(aid):
                        written_uri = (
                            f"file://{written_path_holder[0]}"
                            if written_path_holder
                            else None
                        )
                        with suppress(Exception):
                            self._artifact_service.cleanup_rendered_files(
                                owner_employee_id=owner_emp_id,
                                artifact_id=aid,
                                rendered_storage_uri=written_uri,
                            )

            if self._is_deleted_or_closed(aid):
                return _WorkerOutcome(record=None), True

            loop = asyncio.get_running_loop()
            write_future: asyncio.Future[Path | None] = loop.run_in_executor(None, _guarded_write)
            self._track_inflight_write(
                owner_employee_id=owner_emp_id,
                artifact_id=aid,
                future=write_future,
            )

            try:
                rendered_path = await asyncio.shield(write_future)
            except asyncio.CancelledError:
                self._schedule_orphan_write_cleanup(
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    write_future=write_future,
                    written_path_holder=written_path_holder,
                )
                raise
            except Exception as exc:
                logger.warning(
                    "artifact_render_disk_write_failed artifact_id=%s error_type=%s",
                    aid,
                    type(exc).__name__,
                )
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                )
                if self._is_deleted_or_closed(aid):
                    return _WorkerOutcome(record=None), True
                failed = await self._safe_update_render_state(
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    render_status="failed",
                    render_workflow_id=wf_id,
                    render_error_code="render_write_failed",
                )
                return _WorkerOutcome(record=failed), True

            if rendered_path is None or self._is_deleted_or_closed(aid):
                rendered_uri_opt = f"file://{rendered_path}" if rendered_path is not None else None
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    rendered_storage_uri=rendered_uri_opt,
                )
                return _WorkerOutcome(record=None), True

            rendered_uri = f"file://{rendered_path}"
            rendered_sha256 = hashlib.sha256(pdf_bytes).hexdigest()
            rendered_size_bytes = len(pdf_bytes)
            try:
                updated = await self._repo.update_render_state(
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    render_status="ready",
                    rendered_storage_uri=rendered_uri,
                    rendered_mime_type="application/pdf",
                    rendered_size_bytes=rendered_size_bytes,
                    rendered_sha256=rendered_sha256,
                    rendered_page_count=page_count,
                    render_workflow_id=wf_id,
                    render_gap_id=None,
                    render_error_code=None,
                    mark_rendered_now=True,
                )
            except asyncio.CancelledError:
                if self._is_artifact_deleted_anywhere(aid):
                    self._schedule_post_delete_cleanup(
                        owner_employee_id=owner_emp_id,
                        artifact_id=aid,
                        rendered_storage_uri=rendered_uri,
                    )
                raise
            except Exception as exc:
                logger.warning(
                    "artifact_render_ready_db_failed artifact_id=%s error_type=%s",
                    aid,
                    type(exc).__name__,
                )
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    rendered_storage_uri=rendered_uri,
                )
                return _WorkerOutcome(record=None), True

            if updated is None or self._is_artifact_deleted_anywhere(aid):
                # 并发删除竞态保护：原件已删除，立即清理刚落盘 PDF 与空目录，零孤儿文件。
                await asyncio.to_thread(
                    self._artifact_service.cleanup_rendered_files,
                    owner_employee_id=owner_emp_id,
                    artifact_id=aid,
                    rendered_storage_uri=rendered_uri,
                )
                return _WorkerOutcome(record=None), True

            return _WorkerOutcome(record=updated), True

        # 未知状态兜底降级为 failed
        if self._is_deleted(record.artifact_id):
            return _WorkerOutcome(record=None), True
        failed = await self._safe_update_render_state(
            owner_employee_id=record.employee_id,
            artifact_id=record.artifact_id,
            render_status="failed",
            render_workflow_id=wf_id,
            render_gap_id=gap_id,
            render_error_code="mcp_unexpected_status",
        )
        return _WorkerOutcome(record=failed), True

    async def _execute_initial_conversion(
        self,
        *,
        record: ArtifactRecord,
        source_bytes: bytes,
        request_text: str,
    ) -> _WorkerOutcome:
        assert self._mcp_client is not None
        staged_file_id: str | None = None
        should_cleanup_staged = False
        try:
            if self._closed or self._is_deleted(record.artifact_id):
                return _WorkerOutcome(record=None)

            staged = await self._mcp_client.upload_file(
                filename=record.filename,
                content_bytes=source_bytes,
                mime_type=record.mime_type,
            )
            staged_file_id = staged.file_id

            if self._closed or self._is_deleted(record.artifact_id):
                should_cleanup_staged = not self._closed
                return _WorkerOutcome(record=None)

            call_result = await self._mcp_client.call_conch(
                request=request_text,
                file_ids=(staged_file_id,),
                request_id=f"wisp-ingest-{record.artifact_id}",
                caller_app=_INGEST_CALLER_APP,
                on_progress=None,
            )
            outcome, should_cleanup_staged = await self._handle_conch_result(
                record=record,
                call_result=call_result,
                staged_file_id=staged_file_id,
            )
            return outcome
        except asyncio.CancelledError:
            raise
        except ServiceUnavailableError as exc:
            logger.warning(
                "artifact_render_mcp_unavailable artifact_id=%s code=%s",
                record.artifact_id,
                exc.code,
            )
            if staged_file_id is not None and exc.code != "mcp_conch_timeout":
                should_cleanup_staged = True
            if self._closed or self._is_deleted(record.artifact_id):
                return _WorkerOutcome(record=None)
            failed = await self._safe_update_render_state(
                owner_employee_id=record.employee_id,
                artifact_id=record.artifact_id,
                render_status="failed",
                render_error_code=_sanitize_error_code(exc.code, fallback="mcp_unavailable"),
            )
            return _WorkerOutcome(record=failed)
        except Exception as exc:
            logger.warning(
                "artifact_render_unexpected_error artifact_id=%s error_type=%s",
                record.artifact_id,
                type(exc).__name__,
            )
            if staged_file_id is not None:
                should_cleanup_staged = True
            if self._closed or self._is_deleted(record.artifact_id):
                return _WorkerOutcome(record=None)
            failed = await self._safe_update_render_state(
                owner_employee_id=record.employee_id,
                artifact_id=record.artifact_id,
                render_status="failed",
                render_error_code="render_internal_error",
            )
            return _WorkerOutcome(record=failed)
        finally:
            if should_cleanup_staged and staged_file_id is not None and not self._closed:
                await self._cleanup_staged_file(staged_file_id)

    async def _run_continuation_loop(
        self,
        *,
        record: ArtifactRecord,
        continuation_id: str,
        staged_file_id: str | None,
        request_text: str,
    ) -> None:
        assert self._mcp_client is not None
        current_record = record
        current_continuation_id = continuation_id
        should_cleanup_staged = False
        try:
            for round_idx in range(self._continuation_max_rounds):
                if self._closed or self._is_deleted(record.artifact_id):
                    return
                delay = self._compute_poll_delay(round_idx)
                if delay > 0.0:
                    await asyncio.sleep(delay)
                if self._closed or self._is_deleted(record.artifact_id):
                    return
                try:
                    call_result = await self._mcp_client.call_conch(
                        request=request_text,
                        file_ids=(),
                        continuation_id=current_continuation_id,
                        request_id=None,
                        caller_app=_INGEST_CALLER_APP,
                        on_progress=None,
                    )
                except asyncio.CancelledError:
                    raise
                except ServiceUnavailableError as exc:
                    logger.warning(
                        "artifact_render_continuation_unavailable artifact_id=%s code=%s",
                        record.artifact_id,
                        exc.code,
                    )
                    if staged_file_id is not None and exc.code != "mcp_conch_timeout":
                        should_cleanup_staged = True
                    if not self._closed and not self._is_deleted(record.artifact_id):
                        await self._safe_update_render_state(
                            owner_employee_id=record.employee_id,
                            artifact_id=record.artifact_id,
                            render_status="failed",
                            render_workflow_id=current_continuation_id[:128],
                            render_error_code=_sanitize_error_code(exc.code, fallback="mcp_unavailable"),
                        )
                    return
                except Exception as exc:
                    logger.warning(
                        "artifact_render_continuation_error artifact_id=%s error_type=%s",
                        record.artifact_id,
                        type(exc).__name__,
                    )
                    if staged_file_id is not None:
                        should_cleanup_staged = True
                    if not self._closed and not self._is_deleted(record.artifact_id):
                        await self._safe_update_render_state(
                            owner_employee_id=record.employee_id,
                            artifact_id=record.artifact_id,
                            render_status="failed",
                            render_workflow_id=current_continuation_id[:128],
                            render_error_code="render_internal_error",
                        )
                    return

                outcome, cleanup_now = await self._handle_conch_result(
                    record=current_record,
                    call_result=call_result,
                    staged_file_id=staged_file_id,
                )
                if cleanup_now:
                    should_cleanup_staged = True
                if outcome.continuation_id is None:
                    return
                current_continuation_id = outcome.continuation_id
                if outcome.record is not None:
                    current_record = outcome.record

            if not self._closed and not self._is_deleted(record.artifact_id):
                await self._safe_update_render_state(
                    owner_employee_id=record.employee_id,
                    artifact_id=record.artifact_id,
                    render_status="failed",
                    render_workflow_id=current_continuation_id[:128],
                    render_error_code="render_continuation_timeout",
                )
        except asyncio.CancelledError:
            raise
        finally:
            if should_cleanup_staged and staged_file_id is not None and not self._closed:
                await self._cleanup_staged_file(staged_file_id)

    async def _finalize_timed_out_worker(
        self,
        *,
        record: ArtifactRecord,
        worker_task: asyncio.Task[_WorkerOutcome],
        request_text: str,
    ) -> None:
        try:
            outcome = await worker_task
        except asyncio.CancelledError:
            if not worker_task.done():
                worker_task.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await worker_task
            raise
        except Exception as exc:
            logger.warning(
                "artifact_render_timed_out_worker_error artifact_id=%s error_type=%s",
                record.artifact_id,
                type(exc).__name__,
            )
            return

        if outcome.continuation_id and not self._closed and not self._is_deleted(record.artifact_id):
            await self._run_continuation_loop(
                record=outcome.record or record,
                continuation_id=outcome.continuation_id,
                staged_file_id=outcome.staged_file_id,
                request_text=request_text,
            )

    async def maybe_convert_on_upload(self, record: ArtifactRecord) -> ArtifactRecord:
        """上传原件后触发自动转换（短同步窗内等待，超时或 in_progress 无缝转受控后台，绝不阻断 201）。"""
        if self._closed:
            return record
        if not self._mcp_settings.artifact_auto_convert_enabled or self._mcp_client is None:
            return record
        if (
            record.sensitivity_level == "sensitive"
            and not self._mcp_settings.artifact_convert_allow_sensitive
        ):
            return record
        if self._is_deleted(record.artifact_id):
            return record

        try:
            source_bytes = await asyncio.to_thread(
                self._artifact_service.read_original_artifact_bytes,
                record.storage_uri,
            )
        except Exception as exc:
            logger.warning(
                "artifact_render_source_read_failed artifact_id=%s error_type=%s",
                record.artifact_id,
                type(exc).__name__,
            )
            failed = await self._safe_update_render_state(
                owner_employee_id=record.employee_id,
                artifact_id=record.artifact_id,
                render_status="failed",
                render_error_code="source_read_failed",
            )
            return failed if failed is not None else record

        if self._is_deleted(record.artifact_id):
            return record

        pending_record = await self._safe_update_render_state(
            owner_employee_id=record.employee_id,
            artifact_id=record.artifact_id,
            render_status="pending",
        )
        if pending_record is None:
            return record

        request_text = _build_conversion_request(record.filename, record.mime_type)
        worker_task: asyncio.Task[_WorkerOutcome] = asyncio.create_task(
            self._execute_initial_conversion(
                record=pending_record,
                source_bytes=source_bytes,
                request_text=request_text,
            )
        )
        self._track_artifact_task(record.artifact_id, worker_task)

        sync_wait = float(self._mcp_settings.artifact_convert_sync_wait_seconds)
        try:
            outcome = await asyncio.wait_for(asyncio.shield(worker_task), timeout=sync_wait)
        except asyncio.TimeoutError:
            if self._closed:
                worker_task.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await worker_task
                return pending_record
            handoff_task = asyncio.create_task(
                self._finalize_timed_out_worker(
                    record=pending_record,
                    worker_task=worker_task,
                    request_text=request_text,
                )
            )
            self._track_background_task(record.artifact_id, handoff_task)
            return pending_record
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling() > 0:
                raise
            return pending_record
        except Exception as exc:
            logger.warning(
                "artifact_render_sync_unexpected_error artifact_id=%s error_type=%s",
                record.artifact_id,
                type(exc).__name__,
            )
            return pending_record

        if outcome.continuation_id and not self._closed and not self._is_deleted(record.artifact_id):
            cont_task = asyncio.create_task(
                self._run_continuation_loop(
                    record=outcome.record or pending_record,
                    continuation_id=outcome.continuation_id,
                    staged_file_id=outcome.staged_file_id,
                    request_text=request_text,
                )
            )
            self._track_background_task(record.artifact_id, cont_task)

        return outcome.record if outcome.record is not None else pending_record
