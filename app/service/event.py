"""Day-1 事件台账服务层：封装 wisp_events / wisp_event_items 幂等建档、续接、合并、活动探测与归档队列。"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

from app.model import (
    EventCommitResult,
    EventEdgeInput,
    EventEdgeRecord,
    EventItemInput,
    EventItemRecord,
    EventRecord,
    EventStatus,
    EventTopology,
    Stage2Status,
)
from app.repository.event import EventRepository

from .errors import map_repository_error

if TYPE_CHECKING:
    from .artifact import ArtifactService
    from .work_note import WorkNoteService


class EventService:
    """面向后台交互链挖掘与 Stage 3 增量消费的事件服务层。"""

    def __init__(
        self,
        repo: EventRepository,
        *,
        artifact_service: ArtifactService | None = None,
        work_note_service: WorkNoteService | None = None,
    ) -> None:
        self._repo = repo
        self._artifact_service = artifact_service
        self._work_note_service = work_note_service

    async def _resolve_evidence_note_contents(
        self,
        edges: Sequence[EventEdgeInput] | None,
        *,
        event_ids: Sequence[str] = (),
    ) -> dict[str, str] | None:
        if self._work_note_service is None or not edges:
            return None
        if not any(str(e.reason or "").strip() for e in edges):
            return None
        note_ids: list[str] = []
        for edge in edges:
            raw = edge.evidence_note_id
            if raw is not None and str(raw).strip():
                note_ids.append(str(raw).strip())
        for eid in event_ids:
            if eid and str(eid).strip():
                existing_edges = await self._repo.list_event_edges(eid)
                for edge in existing_edges:
                    if edge.evidence_note_id and str(edge.evidence_note_id).strip():
                        note_ids.append(str(edge.evidence_note_id).strip())
        unique_ids = list(dict.fromkeys(note_ids))
        if not unique_ids:
            return None
        notes_map = await self._work_note_service.get_notes_by_ids_for_background(unique_ids)
        return {nid: note.content for nid, note in notes_map.items()}

    async def _resolve_sealed_guard(
        self,
        *,
        edges: Sequence[EventEdgeInput] | None,
        sealed_guard: Any | None,
        event_ids: Sequence[str] = (),
        relay_ids: Sequence[str] = (),
    ) -> Any | None:
        if sealed_guard is not None:
            return sealed_guard
        if self._artifact_service is None or not edges:
            return None
        if not any(str(e.reason or "").strip() for e in edges):
            return None
        emp_ids = await self._repo.list_employee_ids_for_dag_scope(
            event_ids=event_ids,
            relay_ids=relay_ids,
        )
        if not emp_ids:
            return None
        return await self._artifact_service.build_sealed_text_guard_for_employees(emp_ids)

    async def get_event(self, event_id: str) -> EventRecord | None:
        try:
            return await self._repo.get_event(event_id)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_event_items(self, event_id: str) -> list[EventItemRecord]:
        try:
            return await self._repo.list_event_items(event_id)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_event_edges(self, event_id: str) -> list[EventEdgeRecord]:
        try:
            return await self._repo.list_event_edges(event_id)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def get_event_topology(self, event_id: str) -> EventTopology:
        try:
            return await self._repo.get_event_topology(event_id)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def get_by_idempotency_key(self, idempotency_key: str) -> EventCommitResult | None:
        try:
            return await self._repo.get_by_idempotency_key(idempotency_key)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def get_claimed_event_for_relay(self, relay_id: str) -> tuple[str, str | None] | None:
        try:
            return await self._repo.get_claimed_event_for_relay(relay_id)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def create_event(
        self,
        *,
        title: str,
        summary: str,
        items: Sequence[EventItemInput],
        edges: Sequence[EventEdgeInput] | None = None,
        cutoff_at: datetime | None = None,
        sealed_guard: Any | None = None,
        status: Literal["open", "awaiting_closure", "done"] = "open",
        stage2_status: Stage2Status = "pending",
        stage2_findings: dict[str, Any] | None = None,
        closure_check: dict[str, Any] | None = None,
        creation_idempotency_key: str | None = None,
        claimed_by_run_id: str | None = None,
    ) -> EventCommitResult:
        try:
            guard = await self._resolve_sealed_guard(
                edges=edges,
                sealed_guard=sealed_guard,
                relay_ids=[it.relay_id for it in items],
            )
            note_contents = await self._resolve_evidence_note_contents(edges)
            return await self._repo.create_event(
                title=title,
                summary=summary,
                items=items,
                edges=edges,
                cutoff_at=cutoff_at,
                sealed_guard=guard,
                evidence_notes_content_map=note_contents,
                status=status,
                stage2_status=stage2_status,
                stage2_findings=stage2_findings,
                closure_check=closure_check,
                creation_idempotency_key=creation_idempotency_key,
                claimed_by_run_id=claimed_by_run_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def append_event(
        self,
        event_id: str,
        *,
        expected_version: int,
        items: Sequence[EventItemInput],
        edges: Sequence[EventEdgeInput] | None = None,
        cutoff_at: datetime | None = None,
        allow_prepend_root: bool = False,
        sealed_guard: Any | None = None,
        summary: str | None = None,
        title: str | None = None,
        stage2_status: Stage2Status | None = None,
        claimed_by_run_id: str | None = None,
    ) -> EventCommitResult:
        try:
            guard = await self._resolve_sealed_guard(
                edges=edges,
                sealed_guard=sealed_guard,
                event_ids=(event_id,),
                relay_ids=[it.relay_id for it in items],
            )
            note_contents = await self._resolve_evidence_note_contents(edges, event_ids=(event_id,))
            return await self._repo.append_event(
                event_id,
                expected_version=expected_version,
                items=items,
                edges=edges,
                cutoff_at=cutoff_at,
                allow_prepend_root=allow_prepend_root,
                sealed_guard=guard,
                evidence_notes_content_map=note_contents,
                summary=summary,
                title=title,
                stage2_status=stage2_status,
                claimed_by_run_id=claimed_by_run_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def merge_events(
        self,
        *,
        source_event_id: str,
        target_event_id: str,
        source_expected_version: int,
        target_expected_version: int,
        extra_items: Sequence[EventItemInput] = (),
        bridge_edges: Sequence[EventEdgeInput] | None = None,
        cutoff_at: datetime | None = None,
        sealed_guard: Any | None = None,
        merged_summary: str | None = None,
        merged_title: str | None = None,
        claimed_by_run_id: str | None = None,
    ) -> tuple[EventRecord, EventRecord]:
        try:
            guard = await self._resolve_sealed_guard(
                edges=bridge_edges,
                sealed_guard=sealed_guard,
                event_ids=(source_event_id, target_event_id),
                relay_ids=[it.relay_id for it in extra_items],
            )
            note_contents = await self._resolve_evidence_note_contents(
                bridge_edges,
                event_ids=(source_event_id, target_event_id),
            )
            return await self._repo.merge_events(
                source_event_id=source_event_id,
                target_event_id=target_event_id,
                source_expected_version=source_expected_version,
                target_expected_version=target_expected_version,
                extra_items=extra_items,
                bridge_edges=bridge_edges,
                cutoff_at=cutoff_at,
                sealed_guard=guard,
                evidence_notes_content_map=note_contents,
                merged_summary=merged_summary,
                merged_title=merged_title,
                claimed_by_run_id=claimed_by_run_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def update_stage2_result(
        self,
        event_id: str,
        *,
        expected_version: int,
        stage2_status: Stage2Status,
        stage2_findings: dict[str, Any],
        summary: str | None = None,
    ) -> EventRecord:
        try:
            return await self._repo.update_stage2_result(
                event_id,
                expected_version=expected_version,
                stage2_status=stage2_status,
                stage2_findings=stage2_findings,
                summary=summary,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_open_staging_events(self, *, limit: int = 100) -> list[EventRecord]:
        try:
            return await self._repo.list_open_staging_events(limit=limit)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_all_open_staging_events(self, *, page_size: int = 200) -> list[EventRecord]:
        try:
            return await self._repo.list_all_open_staging_events(page_size=page_size)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def get_latest_root_or_leaf_activity_at(
        self,
        employee_ids: Sequence[str],
        *,
        up_to: datetime | None = None,
    ) -> datetime | None:
        try:
            return await self._repo.get_latest_root_or_leaf_activity_at(employee_ids, up_to=up_to)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def has_root_or_leaf_activity_since(
        self,
        employee_ids: Sequence[str],
        since_at: datetime,
        *,
        up_to: datetime | None = None,
    ) -> bool:
        try:
            return await self._repo.has_root_or_leaf_activity_since(employee_ids, since_at, up_to=up_to)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def record_closure_check(
        self,
        event_id: str,
        *,
        expected_version: int,
        next_status: Literal["open", "awaiting_closure", "done"],
        closure_check: dict[str, Any],
        summary: str | None = None,
    ) -> EventRecord:
        try:
            return await self._repo.record_closure_check(
                event_id,
                expected_version=expected_version,
                next_status=next_status,
                closure_check=closure_check,
                summary=summary,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def search_active_events(
        self,
        query: str,
        *,
        statuses: Sequence[EventStatus] = ("open", "awaiting_closure", "done"),
        limit: int = 20,
    ) -> list[EventRecord]:
        try:
            return await self._repo.search_active_events(query, statuses=statuses, limit=limit)
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def list_events_pending_ontology_sync(self, *, limit: int = 50) -> list[EventRecord]:
        try:
            return await self._repo.list_events_pending_ontology_sync(limit=limit)
        except Exception as exc:
            raise map_repository_error(exc) from exc
