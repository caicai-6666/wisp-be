"""个人工作笔记服务层：幂等落账、可见性切换、纠偏冲突脱敏与逻辑撤回。"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING

from asyncmy.errors import IntegrityError

from app.model import (
    CorrectWorkNoteResult,
    CreateWorkNoteResult,
    NoteVisibility,
    WithdrawResult,
    WorkNoteRecord,
)
from app.repository.work_note import WorkNoteRepository

from .errors import (
    BusinessConflictError,
    BusinessPolicyError,
    ResourceNotFoundError,
    map_repository_error,
)

if TYPE_CHECKING:
    from .artifact import ArtifactService


def _derive_idempotency_key(*, owner_employee_id: str, prefix: str, parts: Sequence[str]) -> str:
    digest = hashlib.sha256("\x1f".join((owner_employee_id, prefix, *parts)).encode("utf-8")).hexdigest()
    return f"{prefix}:{digest[:32]}"


class WorkNoteService:
    """封装 wisp_work_notes 仓储并统一处理冲突脱敏。"""

    def __init__(
        self,
        repo: WorkNoteRepository,
        *,
        artifact_service: ArtifactService | None = None,
    ) -> None:
        self._repo = repo
        self._artifact_service = artifact_service

    async def _assert_no_sealed_artifact_leak(self, owner_employee_id: str, content: str) -> None:
        """写入或切换为 shareable 前拦截待审/被拒原件 ID 与文本片段，避免污染可共享池。"""
        if self._artifact_service is None or not content:
            return
        fingerprints = await self._artifact_service.list_sealed_artifact_fingerprints(owner_employee_id)
        for artifact_id, snippets in fingerprints:
            if artifact_id in content:
                raise BusinessPolicyError(
                    "sealed_artifact_forbidden",
                    "检测到未审批放行的隔离原件引用，禁止写入或切换为可共享笔记。",
                )
            for snippet in snippets:
                if snippet and snippet in content:
                    raise BusinessPolicyError(
                        "sealed_artifact_forbidden",
                        "检测到未审批放行的隔离原件正文片段，禁止写入或切换为可共享笔记。",
                    )

    async def append_note(
        self,
        owner_employee_id: str,
        *,
        content: str,
        category: str,
        tags: Sequence[str] = (),
        visibility: NoteVisibility = "private",
        idempotency_key: str | None = None,
        source_task_id: str | None = None,
        source_message_id: str | None = None,
    ) -> CreateWorkNoteResult:
        cleaned_content = content.strip()
        cleaned_category = category.strip()
        cleaned_tags = tuple(dict.fromkeys(t.strip() for t in tags if t and t.strip()))
        if visibility == "shareable":
            await self._assert_no_sealed_artifact_leak(owner_employee_id, cleaned_content)
        key = (
            idempotency_key.strip()
            if idempotency_key and idempotency_key.strip()
            else _derive_idempotency_key(
                owner_employee_id=owner_employee_id,
                prefix="append",
                parts=(source_task_id or "", source_message_id or "", cleaned_category, cleaned_content),
            )
        )
        try:
            return await self._repo.create_idempotent(
                owner_employee_id=owner_employee_id,
                idempotency_key=key,
                category=cleaned_category,
                content=cleaned_content,
                tags=cleaned_tags,
                visibility=visibility,
                source_task_id=source_task_id,
                source_message_id=source_message_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_notes(
        self,
        owner_employee_id: str,
        *,
        visibility: NoteVisibility | None = None,
        category: str | None = None,
        query: str | None = None,
        tags: Sequence[str] | None = None,
        since_utc: datetime | None = None,
        until_utc: datetime | None = None,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        safe_limit = max(1, min(int(limit), 200))
        required_tags = {t.strip() for t in (tags or ()) if t and t.strip()}
        fetch_limit = min(200, max(safe_limit, safe_limit * 4)) if required_tags else safe_limit
        try:
            rows = await self._repo.list_for_owner(
                owner_employee_id=owner_employee_id,
                visibility=visibility,
                category=category,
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

    async def update_visibility(
        self,
        owner_employee_id: str,
        *,
        note_id: str,
        visibility: NoteVisibility,
        expected_version: int,
    ) -> WorkNoteRecord:
        try:
            if visibility == "shareable":
                existing = await self._repo.get_for_owner(
                    owner_employee_id=owner_employee_id,
                    note_id=note_id,
                    include_withdrawn=True,
                )
                if existing is None:
                    raise ResourceNotFoundError("note_not_found", "笔记不存在或无权限操作。")
                if existing.withdrawn_at is not None:
                    raise BusinessPolicyError("note_withdrawn", "笔记已撤回，禁止切换可见性。")
                await self._assert_no_sealed_artifact_leak(owner_employee_id, existing.content)
            return await self._repo.update_visibility(
                owner_employee_id=owner_employee_id,
                note_id=note_id,
                visibility=visibility,
                expected_version=expected_version,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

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
        cleaned_content = corrected_content.strip()
        try:
            existing = await self._repo.get_for_owner(
                owner_employee_id=owner_employee_id,
                note_id=target_note_id,
                include_withdrawn=True,
            )
            if existing is None:
                raise ResourceNotFoundError("note_not_found", "笔记不存在或无权限操作。")
            if existing.withdrawn_at is not None:
                raise BusinessPolicyError("note_withdrawn", "目标笔记已撤回，无法继续纠偏。")
            resolved_version = expected_version if expected_version is not None else existing.version
            effective_visibility = visibility if visibility is not None else existing.visibility
            if effective_visibility == "shareable":
                await self._assert_no_sealed_artifact_leak(owner_employee_id, cleaned_content)

            key = (
                idempotency_key.strip()
                if idempotency_key and idempotency_key.strip()
                else _derive_idempotency_key(
                    owner_employee_id=owner_employee_id,
                    prefix="correct",
                    parts=(target_note_id, str(resolved_version), cleaned_content),
                )
            )
            return await self._repo.correct(
                owner_employee_id=owner_employee_id,
                target_note_id=target_note_id,
                expected_version=resolved_version,
                corrected_content=cleaned_content,
                idempotency_key=key,
                visibility=visibility,
                category=category,
                tags=tags,
                source_task_id=source_task_id,
                source_message_id=source_message_id,
            )
        except IntegrityError as exc:
            errno = exc.args[0] if exc.args else None
            if errno == 1062:
                raise BusinessConflictError(
                    "note_idempotency_conflict",
                    "纠偏幂等键已被使用，请更换幂等键或核对现有记录后重试。",
                ) from None
            raise map_repository_error(exc) from None
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def withdraw_note(
        self,
        owner_employee_id: str,
        *,
        note_id: str,
        expected_version: int | None,
    ) -> WithdrawResult:
        try:
            resolved_version = expected_version
            if resolved_version is None:
                existing = await self._repo.get_for_owner(
                    owner_employee_id=owner_employee_id,
                    note_id=note_id,
                    include_withdrawn=True,
                )
                if existing is None:
                    raise ResourceNotFoundError("note_not_found", "笔记不存在或无权限操作。")
                if existing.withdrawn_at is not None:
                    return WithdrawResult(
                        record_id=existing.note_id,
                        withdrawn_at=existing.withdrawn_at,
                        version=existing.version,
                        no_change=True,
                    )
                resolved_version = existing.version

            return await self._repo.withdraw(
                owner_employee_id=owner_employee_id,
                note_id=note_id,
                expected_version=resolved_version,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
