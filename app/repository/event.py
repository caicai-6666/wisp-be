"""wisp_events 与 wisp_event_items 异步仓储：幂等新建、续接重算、合并溯源、结案水位与活动探测。"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any, Literal

from asyncmy.errors import IntegrityError

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    EventCommitResult,
    EventEdgeInput,
    EventEdgeRecord,
    EventItemInput,
    EventItemRecord,
    EventRecord,
    EventStatus,
    EventTopology,
    NotFoundError,
    PolicyViolationError,
    RelayRecord,
    Stage2Status,
    VALID_EVENT_ITEM_ROLES,
    VALID_EVENT_STATUSES,
    VALID_STAGE2_STATUSES,
    WorkNoteRecord,
    dump_json_list,
    dump_json_object,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
    parse_json_list,
    parse_json_object,
    to_mysql_utc_naive,
    validate_and_resolve_event_dag,
    validate_stage2_findings,
)
from .relay import _RELAY_COLUMNS, _row_to_relay
from .work_note import _NOTE_COLUMNS, _row_to_note

_EVENT_COLUMNS = (
    "event_id, title, status, merged_into_event_id, summary, "
    "participant_ids_json, root_employee_ids_json, leaf_employee_ids_json, "
    "stage2_status, stage2_findings_json, closure_check_json, closed_at, "
    "creation_idempotency_key, ontology_synced_version, first_relay_at, last_relay_at, "
    "version, created_at, updated_at"
)

_ITEM_COLUMNS = "event_id, relay_id, role_in_event, hop_order, claimed_by_run_id, claimed_at"

_EDGE_COLUMNS = (
    "event_id, parent_relay_id, child_relay_id, edge_type, link_basis, "
    "evidence_note_id, reason, claimed_by_run_id, created_at"
)


def _row_to_event(row: Sequence[Any]) -> EventRecord:
    return EventRecord(
        event_id=row[0],
        title=row[1],
        status=row[2],
        merged_into_event_id=row[3],
        summary=row[4],
        participant_ids=parse_json_list(row[5]),
        root_employee_ids=parse_json_list(row[6]),
        leaf_employee_ids=parse_json_list(row[7]),
        stage2_status=row[8],
        stage2_findings=parse_json_object(row[9]),
        closure_check=parse_json_object(row[10]),
        closed_at=ensure_utc_datetime(row[11]),
        creation_idempotency_key=row[12],
        ontology_synced_version=int(row[13]),
        first_relay_at=ensure_utc_datetime(row[14]),
        last_relay_at=ensure_utc_datetime(row[15]),
        version=int(row[16]),
        created_at=ensure_utc_datetime(row[17]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[18]),  # type: ignore[arg-type]
    )


def _row_to_item(row: Sequence[Any]) -> EventItemRecord:
    return EventItemRecord(
        event_id=row[0],
        relay_id=row[1],
        role_in_event=row[2],
        hop_order=int(row[3]),
        claimed_by_run_id=row[4],
        claimed_at=ensure_utc_datetime(row[5]),  # type: ignore[arg-type]
    )


def _row_to_edge(row: Sequence[Any]) -> EventEdgeRecord:
    return EventEdgeRecord(
        event_id=row[0],
        parent_relay_id=row[1],
        child_relay_id=row[2],
        edge_type=row[3],
        link_basis=row[4],
        evidence_note_id=row[5],
        reason=row[6],
        claimed_by_run_id=row[7],
        created_at=ensure_utc_datetime(row[8]),  # type: ignore[arg-type]
    )


def _hydrate_notes_map(
    notes_map: dict[str, WorkNoteRecord],
    content_map: Mapping[str, str] | None,
) -> dict[str, WorkNoteRecord]:
    if not content_map:
        return notes_map
    return {
        nid: (replace(note, content=content_map[nid]) if nid in content_map else note)
        for nid, note in notes_map.items()
    }


def _collect_evidence_note_ids(edges: Sequence[EventEdgeInput] | None) -> list[str]:
    if not edges:
        return []
    seen: list[str] = []
    seen_set: set[str] = set()
    for edge in edges:
        raw = edge.evidence_note_id
        if raw is not None and str(raw).strip():
            nid = ensure_uuid_v4(str(raw).strip(), field_name="evidence_note_id")
            if nid not in seen_set:
                seen_set.add(nid)
                seen.append(nid)
    return seen


def _dedupe_ordered(values: Sequence[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(v for v in values if v))


def _compute_topology(
    pairs: Sequence[tuple[EventItemRecord | EventItemInput, RelayRecord]],
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...], datetime | None, datetime | None]:
    """根据事件内关联的交互链与角色/跳数确定性计算参与方、根员工、叶员工与起止时间。"""
    if not pairs:
        return (), (), (), None, None

    # 按真实发生时间优先排序，避免两个独立事件合并后因各自本地 hop_order=0 导致叶节点误判。
    ordered = sorted(pairs, key=lambda p: (p[1].created_at, int(p[0].hop_order), p[1].relay_id))
    participants: list[str] = []
    for _, relay in ordered:
        participants.append(relay.from_employee_id)
        participants.append(relay.to_employee_id)

    first_at = min(relay.created_at for _, relay in ordered)
    last_at = max(relay.created_at for _, relay in ordered)

    relay_ids_in_event = {relay.relay_id for _, relay in ordered}

    def _is_true_root(item: EventItemRecord | EventItemInput, relay: RelayRecord) -> bool:
        if relay.parent_relay_id in relay_ids_in_event:
            return False
        order_key = (relay.created_at, int(item.hop_order), relay.relay_id)
        return not any(
            other_relay.to_employee_id == relay.from_employee_id
            and (other_relay.created_at, int(other_item.hop_order), other_relay.relay_id) < order_key
            for other_item, other_relay in ordered
        )

    roots = _dedupe_ordered(
        [relay.from_employee_id for item, relay in ordered if item.role_in_event == "root_seed" and _is_true_root(item, relay)]
    )
    if not roots:
        roots = _dedupe_ordered([relay.from_employee_id for item, relay in ordered if _is_true_root(item, relay)])
    if not roots:
        roots = _dedupe_ordered(
            [relay.from_employee_id for item, relay in ordered if item.role_in_event == "root_seed"]
        )
    if not roots:
        roots = (ordered[0][1].from_employee_id,)

    parent_ids_in_event = {relay.parent_relay_id for _, relay in ordered if relay.parent_relay_id}
    leaf_candidates: list[str] = []
    for item, relay in ordered:
        order_key = (relay.created_at, int(item.hop_order), relay.relay_id)
        if relay.relay_id in parent_ids_in_event:
            continue
        has_later_outbound = any(
            other_relay.from_employee_id == relay.to_employee_id
            and (other_relay.created_at, int(other_item.hop_order), other_relay.relay_id) > order_key
            for other_item, other_relay in ordered
        )
        if not has_later_outbound:
            leaf_candidates.append(relay.to_employee_id)

    if leaf_candidates:
        leaves = _dedupe_ordered(leaf_candidates)
    else:
        max_hop = max(int(item.hop_order) for item, _ in ordered)
        leaves = _dedupe_ordered(
            [relay.to_employee_id for item, relay in ordered if int(item.hop_order) == max_hop]
        )

    return _dedupe_ordered(participants), roots, leaves, first_at, last_at


def _parse_iso_utc(raw: Any) -> datetime | None:
    if raw is None or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text or text.lower() == "null":
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return ensure_utc_datetime(parsed)


def _validate_items(items: Sequence[EventItemInput]) -> list[EventItemInput]:
    if not items:
        raise ValueError("items 不能为空")
    deduped: dict[str, EventItemInput] = {}
    for item in items:
        rid = ensure_uuid_v4(item.relay_id, field_name="relay_id")
        if item.role_in_event not in VALID_EVENT_ITEM_ROLES:
            raise ValueError(f"非法 role_in_event：{item.role_in_event}")
        deduped[rid] = EventItemInput(
            relay_id=rid,
            role_in_event=item.role_in_event,
            hop_order=int(item.hop_order),
        )
    return list(deduped.values())


class EventRepository:
    """Day-1 交互链暂存与归档事件台账仓储。"""

    def __init__(self, db: MySQLResource, *, agent_owner: str = "agent-core:trees") -> None:
        self.db = db
        self.agent_owner = agent_owner

    async def _fetch_relays_map(self, cur: Any, relay_ids: Sequence[str]) -> dict[str, RelayRecord]:
        placeholders = ",".join(["%s"] * len(relay_ids))
        await cur.execute(
            f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id IN ({placeholders})",
            tuple(relay_ids),
        )
        rows = await cur.fetchall()
        relays = {_row_to_relay(row).relay_id: _row_to_relay(row) for row in rows}
        missing = [rid for rid in relay_ids if rid not in relays]
        if missing:
            raise NotFoundError("relay_not_found", f"关联的交互记录不存在：{missing[0]}")
        return relays

    async def _load_event_items_in_tx(self, cur: Any, event_id: str) -> list[EventItemRecord]:
        await cur.execute(
            f"SELECT {_ITEM_COLUMNS} FROM wisp_event_items WHERE event_id = %s "
            "ORDER BY hop_order ASC, claimed_at ASC, relay_id ASC",
            (event_id,),
        )
        return [_row_to_item(row) for row in await cur.fetchall()]

    async def _load_event_edges_in_tx(self, cur: Any, event_id: str) -> list[EventEdgeRecord]:
        await cur.execute(
            f"SELECT {_EDGE_COLUMNS} FROM wisp_event_edges WHERE event_id = %s "
            "ORDER BY created_at ASC, parent_relay_id ASC, child_relay_id ASC",
            (event_id,),
        )
        return [_row_to_edge(row) for row in await cur.fetchall()]

    async def _fetch_notes_map_in_tx(
        self,
        cur: Any,
        note_ids: Sequence[str],
        *,
        for_share: bool = False,
    ) -> dict[str, WorkNoteRecord]:
        unique_ids = sorted(dict.fromkeys(ensure_uuid_v4(nid, field_name="evidence_note_id") for nid in note_ids))
        if not unique_ids:
            return {}
        lock_sql = " FOR SHARE" if for_share else ""
        result: dict[str, WorkNoteRecord] = {}
        for start in range(0, len(unique_ids), 500):
            chunk = unique_ids[start : start + 500]
            placeholders = ",".join(["%s"] * len(chunk))
            await cur.execute(
                f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes WHERE note_id IN ({placeholders}) ORDER BY note_id ASC{lock_sql}",
                tuple(chunk),
            )
            for row in await cur.fetchall():
                note = _row_to_note(row)
                result[note.note_id] = note
        return result

    async def _load_pairs_in_tx(
        self,
        cur: Any,
        event_id: str,
    ) -> tuple[list[EventItemRecord], list[tuple[EventItemRecord, RelayRecord]]]:
        items = await self._load_event_items_in_tx(cur, event_id)
        if not items:
            return [], []
        relays_map = await self._fetch_relays_map(cur, [item.relay_id for item in items])
        return items, [(item, relays_map[item.relay_id]) for item in items]

    async def get_event(self, event_id: str) -> EventRecord | None:
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (eid,))
                row = await cur.fetchone()
        return _row_to_event(row) if row else None

    async def get_by_idempotency_key(self, idempotency_key: str) -> EventCommitResult | None:
        cleaned = idempotency_key.strip()
        if not cleaned:
            return None
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE creation_idempotency_key = %s LIMIT 1",
                    (cleaned,),
                )
                row = await cur.fetchone()
                if row is None:
                    return None
                event = _row_to_event(row)
                items = await self._load_event_items_in_tx(cur, event.event_id)
                edges = await self._load_event_edges_in_tx(cur, event.event_id)
        return EventCommitResult(
            event=event,
            items=tuple(items),
            deduplicated=True,
            reopened=False,
            edges=tuple(edges),
        )

    async def list_event_items(self, event_id: str) -> list[EventItemRecord]:
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                return await self._load_event_items_in_tx(cur, eid)

    async def list_event_edges(self, event_id: str) -> list[EventEdgeRecord]:
        """只读返回事件全部显式因果 DAG 边。"""
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                return await self._load_event_edges_in_tx(cur, eid)

    async def get_event_topology(self, event_id: str) -> EventTopology:
        """只读计算并返回事件根、活跃分支末端、各节点 DAG 深度与完整边集合。"""
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (eid,))
                event_row = await cur.fetchone()
                if event_row is None:
                    raise NotFoundError("event_not_found", "事件不存在。")
                event = _row_to_event(event_row)
                items = await self._load_event_items_in_tx(cur, eid)
                edges = await self._load_event_edges_in_tx(cur, eid)
                if not items:
                    return EventTopology(
                        event_id=eid,
                        root_relay_ids=(),
                        open_tip_relay_ids=(),
                        node_depths={},
                        edges=tuple(edges),
                        participant_ids=event.participant_ids,
                        root_employee_ids=event.root_employee_ids,
                        leaf_employee_ids=event.leaf_employee_ids,
                    )
                relays_map = await self._fetch_relays_map(cur, [it.relay_id for it in items])
        note_ids = [e.evidence_note_id for e in edges if e.evidence_note_id]
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                notes_map = await self._fetch_notes_map_in_tx(cur, note_ids, for_share=False)
        resolved = validate_and_resolve_event_dag(
            relays_map=relays_map,
            existing_relay_ids=frozenset(relays_map.keys()),
            existing_edges=edges,
            proposed_edges=None,
            evidence_notes_map=notes_map,
            allow_legacy_backfill=False,
            require_connected=False,
        )
        return EventTopology(
            event_id=eid,
            root_relay_ids=resolved.root_relay_ids,
            open_tip_relay_ids=resolved.open_tip_relay_ids,
            node_depths=resolved.node_depths,
            edges=tuple(edges),
            participant_ids=resolved.participant_ids,
            root_employee_ids=resolved.root_employee_ids,
            leaf_employee_ids=resolved.leaf_employee_ids,
        )

    async def get_claimed_event_for_relay(self, relay_id: str) -> tuple[str, str | None] | None:
        """查询某个 relay_id 最早被认领的事件 (event_id, claimed_by_run_id)，供重启幂等核对。"""
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT event_id, claimed_by_run_id FROM wisp_event_items "
                    "WHERE relay_id = %s ORDER BY claimed_at ASC, event_id ASC LIMIT 1",
                    (rid,),
                )
                row = await cur.fetchone()
        return (str(row[0]), str(row[1]) if row[1] is not None else None) if row else None

    async def list_employee_ids_for_dag_scope(
        self,
        *,
        event_ids: Sequence[str] = (),
        relay_ids: Sequence[str] = (),
    ) -> tuple[str, ...]:
        """只读收集给定事件与交互涉及的参与员工 ID，供敏感原件 reason 防线使用。"""
        safe_event_ids: list[str] = []
        for raw_eid in event_ids:
            try:
                safe_event_ids.append(ensure_uuid_v4(str(raw_eid).strip(), field_name="event_id"))
            except ValueError:
                continue
        safe_relay_ids: list[str] = []
        for raw_rid in relay_ids:
            try:
                safe_relay_ids.append(ensure_uuid_v4(str(raw_rid).strip(), field_name="relay_id"))
            except ValueError:
                continue
        unique_eids = list(dict.fromkeys(safe_event_ids))
        unique_rids = list(dict.fromkeys(safe_relay_ids))
        if not unique_eids and not unique_rids:
            return ()
        emp_ids: set[str] = set()
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                if unique_eids:
                    for start in range(0, len(unique_eids), 500):
                        chunk = unique_eids[start : start + 500]
                        ph = ",".join(["%s"] * len(chunk))
                        await cur.execute(
                            f"SELECT relay_id FROM wisp_event_items WHERE event_id IN ({ph})",
                            tuple(chunk),
                        )
                        for row in await cur.fetchall():
                            unique_rids.append(str(row[0]))
                unique_rids = list(dict.fromkeys(unique_rids))
                for start in range(0, len(unique_rids), 500):
                    chunk = unique_rids[start : start + 500]
                    ph = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        f"SELECT from_employee_id, to_employee_id FROM wisp_relays WHERE relay_id IN ({ph})",
                        tuple(chunk),
                    )
                    for row in await cur.fetchall():
                        emp_ids.add(str(row[0]))
                        emp_ids.add(str(row[1]))
        return tuple(sorted(emp_ids))

    async def create_event(
        self,
        *,
        title: str,
        summary: str,
        items: Sequence[EventItemInput],
        edges: Sequence[EventEdgeInput] | None = None,
        cutoff_at: datetime | None = None,
        sealed_guard: Any | None = None,
        evidence_notes_content_map: Mapping[str, str] | None = None,
        status: Literal["open", "awaiting_closure", "done"] = "open",
        stage2_status: Stage2Status = "pending",
        stage2_findings: dict[str, Any] | None = None,
        closure_check: dict[str, Any] | None = None,
        creation_idempotency_key: str | None = None,
        claimed_by_run_id: str | None = None,
        event_id: str | None = None,
    ) -> EventCommitResult:
        cleaned_title = title.strip()
        cleaned_summary = summary.strip()
        if not cleaned_title or len(cleaned_title) > 200:
            raise ValueError("title 必须为 1..200 字符")
        if not cleaned_summary:
            raise ValueError("summary 不能为空")
        if status not in {"open", "awaiting_closure", "done"}:
            raise ValueError(f"新建事件不支持状态：{status}")
        if stage2_status not in VALID_STAGE2_STATUSES:
            raise ValueError(f"非法 stage2_status：{stage2_status}")
        validated_items = _validate_items(items)
        idem_key: str | None = None
        if creation_idempotency_key is not None:
            cleaned_key = creation_idempotency_key.strip()
            if not cleaned_key or len(cleaned_key) > 128:
                raise ValueError("creation_idempotency_key 必须为 1..128 字符非空字符串")
            idem_key = cleaned_key
        run_id = claimed_by_run_id.strip()[:64] if claimed_by_run_id and claimed_by_run_id.strip() else None
        eid = ensure_uuid_v4(event_id, field_name="event_id") if event_id else new_uuid_v4()
        findings_json = dump_json_object(validate_stage2_findings(stage2_findings))
        closure_json = dump_json_object(closure_check)
        note_ids = _collect_evidence_note_ids(edges)

        if idem_key is not None:
            existing = await self.get_by_idempotency_key(idem_key)
            if existing is not None:
                return existing

        try:
            async with self.db.transaction() as cur:
                relays_map = await self._fetch_relays_map(cur, [item.relay_id for item in validated_items])
                notes_map = _hydrate_notes_map(
                    await self._fetch_notes_map_in_tx(cur, note_ids, for_share=True),
                    evidence_notes_content_map,
                )
                resolved = validate_and_resolve_event_dag(
                    relays_map=relays_map,
                    existing_relay_ids=frozenset(),
                    existing_edges=(),
                    proposed_edges=edges,
                    evidence_notes_map=notes_map,
                    cutoff_at=cutoff_at,
                    allow_legacy_backfill=(edges is None),
                    require_connected=True,
                    sealed_guard=sealed_guard,
                )
                closed_sql = "UTC_TIMESTAMP(6)" if status == "done" else "NULL"
                await cur.execute(
                    f"INSERT INTO wisp_events ({_EVENT_COLUMNS}) VALUES ("
                    "%s, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, "
                    f"{closed_sql}, %s, 0, %s, %s, 1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (
                        eid,
                        cleaned_title,
                        status,
                        cleaned_summary,
                        dump_json_list(resolved.participant_ids),
                        dump_json_list(resolved.root_employee_ids),
                        dump_json_list(resolved.leaf_employee_ids),
                        stage2_status,
                        findings_json,
                        closure_json,
                        idem_key,
                        to_mysql_utc_naive(resolved.first_relay_at) if resolved.first_relay_at is not None else None,
                        to_mysql_utc_naive(resolved.last_relay_at) if resolved.last_relay_at is not None else None,
                    ),
                )
                for item in validated_items:
                    depth = resolved.node_depths[item.relay_id]
                    await cur.execute(
                        f"INSERT INTO wisp_event_items ({_ITEM_COLUMNS}) "
                        "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                        (eid, item.relay_id, item.role_in_event, depth, run_id),
                    )
                for edge in resolved.edges:
                    await cur.execute(
                        f"INSERT INTO wisp_event_edges ({_EDGE_COLUMNS}) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                        (
                            eid,
                            edge.parent_relay_id,
                            edge.child_relay_id,
                            edge.edge_type,
                            edge.link_basis,
                            edge.evidence_note_id,
                            edge.reason,
                            run_id,
                        ),
                    )
                await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (eid,))
                event_row = await cur.fetchone()
                stored_items = await self._load_event_items_in_tx(cur, eid)
                stored_edges = await self._load_event_edges_in_tx(cur, eid)
        except IntegrityError as exc:
            if idem_key is not None and exc.args and exc.args[0] == 1062:
                # 事务已回滚，在新连接读出并发赢家的已提交事件，避免 REPEATABLE READ 旧快照看不到。
                existing = await self.get_by_idempotency_key(idem_key)
                if existing is not None:
                    return existing
            raise
        assert event_row is not None
        return EventCommitResult(
            event=_row_to_event(event_row),
            items=tuple(stored_items),
            deduplicated=False,
            reopened=False,
            edges=tuple(stored_edges),
        )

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
        evidence_notes_content_map: Mapping[str, str] | None = None,
        summary: str | None = None,
        title: str | None = None,
        stage2_status: Stage2Status | None = None,
        claimed_by_run_id: str | None = None,
    ) -> EventCommitResult:
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        validated_items = _validate_items(items)
        if stage2_status is not None and stage2_status not in VALID_STAGE2_STATUSES:
            raise ValueError(f"非法 stage2_status：{stage2_status}")
        run_id = claimed_by_run_id.strip()[:64] if claimed_by_run_id and claimed_by_run_id.strip() else None
        proposed_note_ids = _collect_evidence_note_ids(edges)

        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s FOR UPDATE",
                (eid,),
            )
            current_row = await cur.fetchone()
            if current_row is None:
                raise NotFoundError("event_not_found", "事件不存在。")
            current = _row_to_event(current_row)
            if current.status in {"merged", "done"}:
                raise ConflictError("event_not_appendable", f"当前事件状态 {current.status} 不允许续接。")
            if current.version != expected_version:
                raise ConflictError("event_version_conflict", "事件版本已变更，请刷新后重试。")

            existing_items = await self._load_event_items_in_tx(cur, eid)
            existing_edges = await self._load_event_edges_in_tx(cur, eid)
            existing_ids = {it.relay_id for it in existing_items}
            existing_edge_keys = {(e.parent_relay_id, e.child_relay_id) for e in existing_edges}
            all_relay_ids = list(dict.fromkeys([*(it.relay_id for it in existing_items), *(it.relay_id for it in validated_items)]))
            relays_map = await self._fetch_relays_map(cur, all_relay_ids)
            all_note_ids = list(
                dict.fromkeys(
                    [*(e.evidence_note_id for e in existing_edges if e.evidence_note_id), *proposed_note_ids]
                )
            )
            notes_map = _hydrate_notes_map(
                await self._fetch_notes_map_in_tx(cur, all_note_ids, for_share=True),
                evidence_notes_content_map,
            )

            # 落库前先完成整图 DAG 校验；任一失败直接回滚零脏数据。
            resolved = validate_and_resolve_event_dag(
                relays_map=relays_map,
                existing_relay_ids=(frozenset() if allow_prepend_root else existing_ids),
                existing_edges=existing_edges,
                proposed_edges=edges,
                evidence_notes_map=notes_map,
                cutoff_at=cutoff_at,
                allow_legacy_backfill=(edges is None),
                require_connected=True,
                sealed_guard=sealed_guard,
            )
            new_items = [it for it in validated_items if it.relay_id not in existing_ids]
            new_edges = [
                e for e in resolved.edges if (e.parent_relay_id, e.child_relay_id) not in existing_edge_keys
            ]

            next_title = title.strip() if title and title.strip() else current.title
            if len(next_title) > 200:
                raise ValueError("title 长度不能超过 200 字符")
            next_summary = summary.strip() if summary and summary.strip() else current.summary
            next_stage2 = stage2_status if stage2_status is not None else current.stage2_status
            has_metadata_change = (
                next_title != current.title
                or next_summary != current.summary
                or next_stage2 != current.stage2_status
            )
            # 纯重放已认领 relay/edge 且无元数据变更时，不改状态、不递增 version、不刷新 updated_at。
            if not new_items and not new_edges and not has_metadata_change:
                return EventCommitResult(
                    event=current,
                    items=tuple(existing_items),
                    deduplicated=True,
                    reopened=False,
                    edges=tuple(existing_edges),
                )

            added_count = 0
            for item in new_items:
                depth = resolved.node_depths[item.relay_id]
                await cur.execute(
                    f"INSERT IGNORE INTO wisp_event_items ({_ITEM_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                    (eid, item.relay_id, item.role_in_event, depth, run_id),
                )
                added_count += int(cur.rowcount or 0)

            for edge in new_edges:
                await cur.execute(
                    f"INSERT IGNORE INTO wisp_event_edges ({_EDGE_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                    (
                        eid,
                        edge.parent_relay_id,
                        edge.child_relay_id,
                        edge.edge_type,
                        edge.link_basis,
                        edge.evidence_note_id,
                        edge.reason,
                        run_id,
                    ),
                )

            # 统一将事件内所有节点 hop_order 更新为真实 DAG 拓扑深度。
            for rid, depth in resolved.node_depths.items():
                await cur.execute(
                    "UPDATE wisp_event_items SET hop_order = %s WHERE event_id = %s AND relay_id = %s",
                    (depth, eid, rid),
                )

            reopened = current.status == "awaiting_closure" and added_count > 0
            next_status: EventStatus = "open" if reopened else current.status

            await cur.execute(
                "UPDATE wisp_events SET title = %s, summary = %s, status = %s, "
                "participant_ids_json = %s, root_employee_ids_json = %s, leaf_employee_ids_json = %s, "
                "stage2_status = %s, first_relay_at = %s, last_relay_at = %s, "
                "version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE event_id = %s AND version = %s",
                (
                    next_title,
                    next_summary,
                    next_status,
                    dump_json_list(resolved.participant_ids),
                    dump_json_list(resolved.root_employee_ids),
                    dump_json_list(resolved.leaf_employee_ids),
                    next_stage2,
                    to_mysql_utc_naive(resolved.first_relay_at) if resolved.first_relay_at is not None else None,
                    to_mysql_utc_naive(resolved.last_relay_at) if resolved.last_relay_at is not None else None,
                    eid,
                    expected_version,
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError("event_version_conflict", "事件版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (eid,))
            updated_row = await cur.fetchone()
            stored_items = await self._load_event_items_in_tx(cur, eid)
            stored_edges = await self._load_event_edges_in_tx(cur, eid)
        assert updated_row is not None
        return EventCommitResult(
            event=_row_to_event(updated_row),
            items=tuple(stored_items),
            deduplicated=False,
            reopened=reopened,
            edges=tuple(stored_edges),
        )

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
        evidence_notes_content_map: Mapping[str, str] | None = None,
        merged_summary: str | None = None,
        merged_title: str | None = None,
        claimed_by_run_id: str | None = None,
    ) -> tuple[EventRecord, EventRecord]:
        src_id = ensure_uuid_v4(source_event_id, field_name="source_event_id")
        tgt_id = ensure_uuid_v4(target_event_id, field_name="target_event_id")
        if src_id == tgt_id:
            raise ValueError("不能将事件合并到自身")
        validated_extra = _validate_items(extra_items) if extra_items else []
        run_id = claimed_by_run_id.strip()[:64] if claimed_by_run_id and claimed_by_run_id.strip() else None
        lock_order = sorted((src_id, tgt_id))
        bridge_note_ids = _collect_evidence_note_ids(bridge_edges)

        async with self.db.transaction() as cur:
            rows_map: dict[str, EventRecord] = {}
            for eid in lock_order:
                await cur.execute(
                    f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s FOR UPDATE",
                    (eid,),
                )
                row = await cur.fetchone()
                if row is None:
                    raise NotFoundError("event_not_found", f"事件不存在：{eid}")
                rows_map[eid] = _row_to_event(row)

            source = rows_map[src_id]
            target = rows_map[tgt_id]
            if source.status == "merged":
                raise PolicyViolationError("event_already_merged", "源事件已处于 merged 状态。")
            if target.status in {"merged", "done"}:
                raise ConflictError("target_event_not_mergeable", f"目标事件状态 {target.status} 不允许合入。")
            if source.version != source_expected_version:
                raise ConflictError("source_event_version_conflict", "源事件版本已变更，请刷新后重试。")
            if target.version != target_expected_version:
                raise ConflictError("target_event_version_conflict", "目标事件版本已变更，请刷新后重试。")

            source_items = await self._load_event_items_in_tx(cur, src_id)
            source_edges = await self._load_event_edges_in_tx(cur, src_id)
            target_items = await self._load_event_items_in_tx(cur, tgt_id)
            target_edges = await self._load_event_edges_in_tx(cur, tgt_id)

            all_relay_ids = list(
                dict.fromkeys(
                    [
                        *(it.relay_id for it in target_items),
                        *(it.relay_id for it in source_items),
                        *(it.relay_id for it in validated_extra),
                    ]
                )
            )
            relays_map = await self._fetch_relays_map(cur, all_relay_ids)
            combined_existing_edges = [*target_edges, *source_edges]
            all_note_ids = list(
                dict.fromkeys(
                    [*(e.evidence_note_id for e in combined_existing_edges if e.evidence_note_id), *bridge_note_ids]
                )
            )
            notes_map = _hydrate_notes_map(
                await self._fetch_notes_map_in_tx(cur, all_note_ids, for_share=True),
                evidence_notes_content_map,
            )
            resolved = validate_and_resolve_event_dag(
                relays_map=relays_map,
                existing_relay_ids=frozenset(),
                existing_edges=combined_existing_edges,
                proposed_edges=bridge_edges,
                evidence_notes_map=notes_map,
                cutoff_at=cutoff_at,
                allow_legacy_backfill=(bridge_edges is None),
                require_connected=True,
                sealed_guard=sealed_guard,
            )

            for item in source_items:
                await cur.execute(
                    f"INSERT IGNORE INTO wisp_event_items ({_ITEM_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                    (
                        tgt_id,
                        item.relay_id,
                        item.role_in_event,
                        resolved.node_depths[item.relay_id],
                        run_id or item.claimed_by_run_id,
                    ),
                )
            for item in validated_extra:
                await cur.execute(
                    f"INSERT IGNORE INTO wisp_event_items ({_ITEM_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                    (
                        tgt_id,
                        item.relay_id,
                        item.role_in_event,
                        resolved.node_depths[item.relay_id],
                        run_id,
                    ),
                )

            source_edge_run_map = {(e.parent_relay_id, e.child_relay_id): e.claimed_by_run_id for e in source_edges}
            for edge in resolved.edges:
                edge_run = run_id or source_edge_run_map.get((edge.parent_relay_id, edge.child_relay_id))
                await cur.execute(
                    f"INSERT IGNORE INTO wisp_event_edges ({_EDGE_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                    (
                        tgt_id,
                        edge.parent_relay_id,
                        edge.child_relay_id,
                        edge.edge_type,
                        edge.link_basis,
                        edge.evidence_note_id,
                        edge.reason,
                        edge_run,
                    ),
                )

            for rid, depth in resolved.node_depths.items():
                await cur.execute(
                    "UPDATE wisp_event_items SET hop_order = %s WHERE event_id = %s AND relay_id = %s",
                    (depth, tgt_id, rid),
                )

            next_target_status: EventStatus = "open" if target.status == "awaiting_closure" else target.status
            next_title = merged_title.strip() if merged_title and merged_title.strip() else target.title
            if len(next_title) > 200:
                raise ValueError("merged_title 长度不能超过 200 字符")
            next_summary = merged_summary.strip() if merged_summary and merged_summary.strip() else target.summary

            await cur.execute(
                "UPDATE wisp_events SET status = 'merged', merged_into_event_id = %s, "
                "version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE event_id = %s AND version = %s",
                (tgt_id, src_id, source_expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("source_event_version_conflict", "源事件版本已变更，请刷新后重试。")

            await cur.execute(
                "UPDATE wisp_events SET title = %s, summary = %s, status = %s, "
                "participant_ids_json = %s, root_employee_ids_json = %s, leaf_employee_ids_json = %s, "
                "first_relay_at = %s, last_relay_at = %s, "
                "version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE event_id = %s AND version = %s",
                (
                    next_title,
                    next_summary,
                    next_target_status,
                    dump_json_list(resolved.participant_ids),
                    dump_json_list(resolved.root_employee_ids),
                    dump_json_list(resolved.leaf_employee_ids),
                    to_mysql_utc_naive(resolved.first_relay_at) if resolved.first_relay_at is not None else None,
                    to_mysql_utc_naive(resolved.last_relay_at) if resolved.last_relay_at is not None else None,
                    tgt_id,
                    target_expected_version,
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError("target_event_version_conflict", "目标事件版本已变更，请刷新后重试。")

            await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (tgt_id,))
            updated_target_row = await cur.fetchone()
            await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (src_id,))
            updated_source_row = await cur.fetchone()
        assert updated_target_row is not None and updated_source_row is not None
        return _row_to_event(updated_target_row), _row_to_event(updated_source_row)

    async def update_stage2_result(
        self,
        event_id: str,
        *,
        expected_version: int,
        stage2_status: Stage2Status,
        stage2_findings: dict[str, Any],
        summary: str | None = None,
    ) -> EventRecord:
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        if stage2_status not in VALID_STAGE2_STATUSES:
            raise ValueError(f"非法 stage2_status：{stage2_status}")
        findings_json = dump_json_object(validate_stage2_findings(stage2_findings))
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s FOR UPDATE",
                (eid,),
            )
            row = await cur.fetchone()
            if row is None:
                raise NotFoundError("event_not_found", "事件不存在。")
            current = _row_to_event(row)
            if current.status == "merged":
                raise ConflictError("event_merged", "已合并事件不允许更新 stage2 结果。")
            if current.version != expected_version:
                raise ConflictError("event_version_conflict", "事件版本已变更，请刷新后重试。")
            next_summary = summary.strip() if summary and summary.strip() else current.summary
            await cur.execute(
                "UPDATE wisp_events SET stage2_status = %s, stage2_findings_json = %s, summary = %s, "
                "version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE event_id = %s AND version = %s",
                (stage2_status, findings_json, next_summary, eid, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("event_version_conflict", "事件版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (eid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_event(updated)

    async def list_open_staging_events(self, *, limit: int = 100) -> list[EventRecord]:
        safe_limit = max(1, min(int(limit), 500))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_EVENT_COLUMNS} FROM wisp_events "
                    "WHERE status IN ('open', 'awaiting_closure') "
                    "ORDER BY COALESCE(last_relay_at, created_at) ASC, created_at ASC, event_id ASC LIMIT %s",
                    (safe_limit,),
                )
                rows = await cur.fetchall()
        return [_row_to_event(row) for row in rows]

    async def list_all_open_staging_events(self, *, page_size: int = 200) -> list[EventRecord]:
        """按 (COALESCE(last_relay_at, created_at), created_at, event_id) 键集分页全量拉取暂存事件。"""
        safe_page = max(1, min(int(page_size), 500))
        collected: list[EventRecord] = []
        cursor_sort: datetime | None = None
        cursor_created: datetime | None = None
        cursor_id: str | None = None
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                while True:
                    if cursor_sort is None or cursor_created is None or cursor_id is None:
                        await cur.execute(
                            f"SELECT {_EVENT_COLUMNS} FROM wisp_events "
                            "WHERE status IN ('open', 'awaiting_closure') "
                            "ORDER BY COALESCE(last_relay_at, created_at) ASC, created_at ASC, event_id ASC LIMIT %s",
                            (safe_page,),
                        )
                    else:
                        await cur.execute(
                            f"SELECT {_EVENT_COLUMNS} FROM wisp_events "
                            "WHERE status IN ('open', 'awaiting_closure') "
                            "AND ("
                            "  COALESCE(last_relay_at, created_at) > %s "
                            "  OR (COALESCE(last_relay_at, created_at) = %s AND created_at > %s) "
                            "  OR (COALESCE(last_relay_at, created_at) = %s AND created_at = %s AND event_id > %s)"
                            ") "
                            "ORDER BY COALESCE(last_relay_at, created_at) ASC, created_at ASC, event_id ASC LIMIT %s",
                            (
                                cursor_sort,
                                cursor_sort,
                                cursor_created,
                                cursor_sort,
                                cursor_created,
                                cursor_id,
                                safe_page,
                            ),
                        )
                    rows = await cur.fetchall()
                    if not rows:
                        break
                    batch = [_row_to_event(row) for row in rows]
                    collected.extend(batch)
                    last = batch[-1]
                    cursor_sort = to_mysql_utc_naive(last.last_relay_at or last.created_at)
                    cursor_created = to_mysql_utc_naive(last.created_at)
                    cursor_id = last.event_id
                    if len(batch) < safe_page:
                        break
        return collected

    async def get_latest_root_or_leaf_activity_at(
        self,
        employee_ids: Sequence[str],
        *,
        up_to: datetime | None = None,
    ) -> datetime | None:
        """只读探测一组根/叶员工在 relays、work_notes、guidance consumed 与 agent-core records 的最新活动时间（可按 up_to 截断）。"""
        unique_ids = list(_dedupe_ordered([eid.strip() for eid in employee_ids if eid and eid.strip()]))
        if not unique_ids:
            return None
        placeholders = ",".join(["%s"] * len(unique_ids))
        up_to_utc = ensure_utc_datetime(up_to) if up_to is not None else None
        up_to_naive = to_mysql_utc_naive(up_to_utc) if up_to_utc is not None else None
        timestamps: list[datetime] = []

        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                if up_to_naive is None:
                    await cur.execute(
                        f"SELECT MAX(GREATEST(created_at, updated_at)) FROM wisp_relays "
                        f"WHERE from_employee_id IN ({placeholders}) OR to_employee_id IN ({placeholders})",
                        tuple(unique_ids + unique_ids),
                    )
                else:
                    await cur.execute(
                        "SELECT MAX(CASE "
                        "  WHEN updated_at <= %s THEN updated_at "
                        "  WHEN created_at <= %s THEN created_at "
                        "  ELSE NULL END) FROM wisp_relays "
                        f"WHERE from_employee_id IN ({placeholders}) OR to_employee_id IN ({placeholders})",
                        (up_to_naive, up_to_naive, *unique_ids, *unique_ids),
                    )
                rel_ts = ensure_utc_datetime((await cur.fetchone())[0])
                if rel_ts is not None:
                    timestamps.append(rel_ts)

                if up_to_naive is None:
                    await cur.execute(
                        f"SELECT MAX(GREATEST(created_at, updated_at)) FROM wisp_work_notes "
                        f"WHERE employee_id IN ({placeholders})",
                        tuple(unique_ids),
                    )
                else:
                    await cur.execute(
                        "SELECT MAX(CASE "
                        "  WHEN updated_at <= %s THEN updated_at "
                        "  WHEN created_at <= %s THEN created_at "
                        "  ELSE NULL END) FROM wisp_work_notes "
                        f"WHERE employee_id IN ({placeholders})",
                        (up_to_naive, up_to_naive, *unique_ids),
                    )
                note_ts = ensure_utc_datetime((await cur.fetchone())[0])
                if note_ts is not None:
                    timestamps.append(note_ts)

                if up_to_naive is None:
                    await cur.execute(
                        f"SELECT MAX(consumed_at), MAX(last_wisp_updated_at) FROM wisp_guidance_notes "
                        f"WHERE employee_id IN ({placeholders})",
                        tuple(unique_ids),
                    )
                else:
                    await cur.execute(
                        "SELECT "
                        "MAX(CASE WHEN consumed_at IS NOT NULL AND consumed_at <= %s THEN consumed_at ELSE NULL END), "
                        "MAX(CASE WHEN last_wisp_updated_at IS NOT NULL AND last_wisp_updated_at <= %s THEN last_wisp_updated_at ELSE NULL END) "
                        f"FROM wisp_guidance_notes WHERE employee_id IN ({placeholders})",
                        (up_to_naive, up_to_naive, *unique_ids),
                    )
                guid_row = await cur.fetchone()
                if guid_row is not None:
                    for raw_guid_ts in guid_row:
                        guid_ts = ensure_utc_datetime(raw_guid_ts)
                        if guid_ts is not None:
                            timestamps.append(guid_ts)

                await cur.execute(
                    f"SELECT wisp_tree_id FROM wisp_employees WHERE employee_id IN ({placeholders})",
                    tuple(unique_ids),
                )
                tree_ids = [row[0] for row in await cur.fetchall() if row and row[0]]
                if tree_ids:
                    scopes = [
                        json.dumps([self.agent_owner, tree_id], ensure_ascii=False, separators=(",", ":")).encode(
                            "utf-8"
                        )
                        for tree_id in tree_ids
                    ]
                    scope_placeholders = ",".join(["%s"] * len(scopes))
                    await cur.execute(
                        "SELECT "
                        "JSON_UNQUOTE(JSON_EXTRACT(value, '$.created_at')), "
                        "JSON_UNQUOTE(JSON_EXTRACT(value, '$.started_at')), "
                        "JSON_UNQUOTE(JSON_EXTRACT(value, '$.finished_at')) "
                        f"FROM records WHERE scope IN ({scope_placeholders}) AND `key` LIKE BINARY %s",
                        (*scopes, b"task:%"),
                    )
                    for row in await cur.fetchall():
                        for raw_ts in row:
                            parsed = _parse_iso_utc(raw_ts)
                            if parsed is not None and (up_to_utc is None or parsed <= up_to_utc):
                                timestamps.append(parsed)

        return max(timestamps) if timestamps else None

    async def has_root_or_leaf_activity_since(
        self,
        employee_ids: Sequence[str],
        since_at: datetime,
        *,
        up_to: datetime | None = None,
    ) -> bool:
        """判断指定根/叶员工在 (since_at, up_to] 内是否产生过任何新交互、新笔记、小纸条消费或对话任务。"""
        latest = await self.get_latest_root_or_leaf_activity_at(employee_ids, up_to=up_to)
        target_since = ensure_utc_datetime(since_at)
        assert target_since is not None
        return latest is not None and latest > target_since

    async def record_closure_check(
        self,
        event_id: str,
        *,
        expected_version: int,
        next_status: Literal["open", "awaiting_closure", "done"],
        closure_check: dict[str, Any],
        summary: str | None = None,
    ) -> EventRecord:
        eid = ensure_uuid_v4(event_id, field_name="event_id")
        if next_status not in {"open", "awaiting_closure", "done"}:
            raise ValueError(f"非法结案核实目标状态：{next_status}")
        payload = dict(closure_check)
        payload.setdefault("last_checked_at", datetime.now(timezone.utc).isoformat())
        closure_json = dump_json_object(payload)

        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s FOR UPDATE",
                (eid,),
            )
            row = await cur.fetchone()
            if row is None:
                raise NotFoundError("event_not_found", "事件不存在。")
            current = _row_to_event(row)
            if current.status not in {"open", "awaiting_closure"}:
                raise ConflictError(
                    "event_not_checkable",
                    f"当前事件状态 {current.status} 不允许执行结案核实或修改归档记录。",
                )
            if current.version != expected_version:
                raise ConflictError("event_version_conflict", "事件版本已变更，请刷新后重试。")
            next_summary = summary.strip() if summary and summary.strip() else current.summary
            closed_sql = "UTC_TIMESTAMP(6)" if next_status == "done" else "NULL"
            await cur.execute(
                f"UPDATE wisp_events SET status = %s, closure_check_json = %s, summary = %s, "
                f"closed_at = {closed_sql}, version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE event_id = %s AND status IN ('open', 'awaiting_closure') AND version = %s",
                (next_status, closure_json, next_summary, eid, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("event_version_conflict", "事件版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_EVENT_COLUMNS} FROM wisp_events WHERE event_id = %s", (eid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_event(updated)

    async def search_active_events(
        self,
        query: str,
        *,
        statuses: Sequence[EventStatus] = ("open", "awaiting_closure", "done"),
        limit: int = 20,
    ) -> list[EventRecord]:
        valid_statuses = [s for s in statuses if s in VALID_EVENT_STATUSES]
        if not valid_statuses:
            raise ValueError("statuses 不能为空且必须是合法事件状态")
        safe_limit = max(1, min(int(limit), 100))
        placeholders = ",".join(["%s"] * len(valid_statuses))
        sql = [
            f"SELECT {_EVENT_COLUMNS} FROM wisp_events",
            f"WHERE status IN ({placeholders})",
        ]
        params: list[Any] = list(valid_statuses)
        cleaned = query.strip()
        if cleaned:
            pattern = f"%{cleaned}%"
            sql.append("AND (title LIKE %s OR summary LIKE %s)")
            params.extend([pattern, pattern])
        sql.append("ORDER BY COALESCE(last_relay_at, updated_at) DESC, event_id DESC LIMIT %s")
        params.append(safe_limit)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_event(row) for row in rows]

    async def list_events_pending_ontology_sync(self, *, limit: int = 50) -> list[EventRecord]:
        """Stage 3 写图唯一准入门槛：严格限定 status = 'done' AND version > ontology_synced_version。"""
        safe_limit = max(1, min(int(limit), 200))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_EVENT_COLUMNS} FROM wisp_events "
                    "WHERE status = 'done' AND version > ontology_synced_version "
                    "ORDER BY closed_at ASC, updated_at ASC, event_id ASC LIMIT %s",
                    (safe_limit,),
                )
                rows = await cur.fetchall()
        return [_row_to_event(row) for row in rows]
