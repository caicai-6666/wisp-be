"""Guidance Box 任务箱服务层：上限受控写入、冷却认领、静默回写、巡检与只读查询。"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Literal

from app.model import GuidanceNoteRecord, GuidancePatrolSummary, GuidanceStatus
from app.repository.guidance_note import GuidanceNoteRepository

from .errors import map_repository_error


class GuidanceNoteService:
    """封装 wisp_guidance_notes Guidance Box 仓储。"""

    def __init__(self, repo: GuidanceNoteRepository) -> None:
        self._repo = repo

    async def leave_note(
        self,
        owner_employee_id: str,
        *,
        topic: str,
        guidance_text: str,
        source_summary: str | None = None,
        source_event_id: str | None = None,
        idempotency_key: str | None = None,
        expires_at: datetime | None = None,
        producer_agent: str = "frozen_avatar",
        priority: int = 50,
        dedup_key: str | None = None,
        remind_interval_hours: int | None = None,
        max_reminders: int | None = None,
        next_remind_at: datetime | None = None,
    ) -> GuidanceNoteRecord:
        try:
            cleaned_event_id = (
                source_event_id.strip() if source_event_id and source_event_id.strip() else None
            )
            cleaned_idem_key = (
                idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None
            )
            if dedup_key is not None:
                cleaned_dedup_key: str | None = dedup_key.strip()
                if not cleaned_dedup_key or len(cleaned_dedup_key) > 128:
                    raise ValueError("dedup_key 必须为 1..128 字符非空字符串")
            else:
                cleaned_dedup_key = None
            return await self._repo.leave_note(
                owner_employee_id=owner_employee_id,
                topic=topic.strip(),
                guidance_text=guidance_text.strip(),
                source_summary=(
                    source_summary.strip() if source_summary and source_summary.strip() else None
                ),
                source_event_id=cleaned_event_id,
                idempotency_key=cleaned_idem_key,
                expires_at=expires_at,
                producer_agent=producer_agent,
                priority=priority,
                dedup_key=cleaned_dedup_key,
                remind_interval_hours=remind_interval_hours,
                max_reminders=max_reminders,
                next_remind_at=next_remind_at,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def claim_due_for_injection(
        self,
        owner_employee_id: str,
        *,
        limit: int = 2,
    ) -> list[GuidanceNoteRecord]:
        try:
            return await self._repo.claim_due_for_injection(
                owner_employee_id=owner_employee_id,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def update_from_wisp(
        self,
        owner_employee_id: str,
        *,
        guidance_id: str,
        expected_version: int,
        status: Literal["in_progress", "done", "failed"],
        note: str,
    ) -> GuidanceNoteRecord:
        try:
            return await self._repo.update_from_wisp(
                owner_employee_id=owner_employee_id,
                guidance_id=guidance_id,
                expected_version=expected_version,
                status=status,
                note=note,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def run_patrol_once(self, *, now: datetime | None = None) -> GuidancePatrolSummary:
        try:
            return await self._repo.run_patrol_once(now=now)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_active(
        self,
        owner_employee_id: str,
        *,
        limit: int | None = None,
    ) -> list[GuidanceNoteRecord]:
        try:
            return await self._repo.list_active_for_owner(
                owner_employee_id=owner_employee_id,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_box_for_employee(
        self,
        owner_employee_id: str,
        *,
        statuses: Sequence[GuidanceStatus] | None = None,
        source_event_id: str | None = None,
        limit: int = 50,
    ) -> list[GuidanceNoteRecord]:
        try:
            return await self._repo.list_box_for_employee(
                owner_employee_id=owner_employee_id,
                statuses=statuses,
                source_event_id=source_event_id,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_by_source_event(
        self,
        source_event_id: str,
        *,
        limit: int = 100,
    ) -> list[GuidanceNoteRecord]:
        try:
            return await self._repo.list_by_source_event(
                source_event_id=source_event_id,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def count_active(self, owner_employee_id: str) -> int:
        try:
            return await self._repo.count_active_for_owner(owner_employee_id=owner_employee_id)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def mark_consumed(
        self,
        owner_employee_id: str,
        *,
        guidance_id: str,
        expected_version: int,
        note: str = "已完成处理",
    ) -> GuidanceNoteRecord:
        try:
            return await self._repo.mark_consumed(
                owner_employee_id=owner_employee_id,
                guidance_id=guidance_id,
                expected_version=expected_version,
                note=note,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def mark_dismissed(
        self,
        owner_employee_id: str,
        *,
        guidance_id: str,
        expected_version: int,
        note: str = "已终止或忽略",
    ) -> GuidanceNoteRecord:
        try:
            return await self._repo.mark_dismissed(
                owner_employee_id=owner_employee_id,
                guidance_id=guidance_id,
                expected_version=expected_version,
                note=note,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
