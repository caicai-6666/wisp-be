"""分身小纸条服务层：上限受控留条、有效列表读取、消费与忽略。"""

from __future__ import annotations

from datetime import datetime

from app.model import GuidanceNoteRecord
from app.repository.guidance_note import GuidanceNoteRepository

from .errors import map_repository_error


class GuidanceNoteService:
    """封装 wisp_guidance_notes 仓储。"""

    def __init__(self, repo: GuidanceNoteRepository) -> None:
        self._repo = repo

    async def leave_note(
        self,
        owner_employee_id: str,
        *,
        topic: str,
        guidance_text: str,
        source_summary: str | None = None,
        expires_at: datetime | None = None,
    ) -> GuidanceNoteRecord:
        try:
            return await self._repo.leave_note(
                owner_employee_id=owner_employee_id,
                topic=topic.strip(),
                guidance_text=guidance_text.strip(),
                source_summary=source_summary.strip() if source_summary and source_summary.strip() else None,
                expires_at=expires_at,
            )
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

    async def mark_consumed(
        self,
        owner_employee_id: str,
        *,
        guidance_id: str,
        expected_version: int,
    ) -> GuidanceNoteRecord:
        try:
            return await self._repo.mark_consumed(
                owner_employee_id=owner_employee_id,
                guidance_id=guidance_id,
                expected_version=expected_version,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def mark_dismissed(
        self,
        owner_employee_id: str,
        *,
        guidance_id: str,
        expected_version: int,
    ) -> GuidanceNoteRecord:
        try:
            return await self._repo.mark_dismissed(
                owner_employee_id=owner_employee_id,
                guidance_id=guidance_id,
                expected_version=expected_version,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
