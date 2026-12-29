"""wisp_external_references 与 wisp_chat_turn_citations 轻量指针仓储。"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ChatTurnCitationRecord,
    ExternalReferenceRecord,
    ReferenceSource,
    ReferenceType,
    VALID_REFERENCE_SOURCES,
    VALID_REFERENCE_TYPES,
    ensure_utc_datetime,
    ensure_uuid_v4,
)


def _validate_ref_type(ref_type: str) -> ReferenceType:
    if ref_type not in VALID_REFERENCE_TYPES:
        raise ValueError(f"非法引用类型：{ref_type}")
    return ref_type  # type: ignore[return-value]


def _validate_ref_source(source: str) -> ReferenceSource:
    if source not in VALID_REFERENCE_SOURCES:
        raise ValueError(f"非法引用来源：{source}")
    return source  # type: ignore[return-value]


def _row_to_ext_ref(row: Sequence[Any]) -> ExternalReferenceRecord:
    return ExternalReferenceRecord(
        employee_id=row[0],
        ref_type=row[1],
        ref_id=row[2],
        source=row[3],
        created_at=ensure_utc_datetime(row[4]),  # type: ignore[arg-type]
        last_referenced_at=ensure_utc_datetime(row[5]),  # type: ignore[arg-type]
    )


def _row_to_turn_citation(row: Sequence[Any]) -> ChatTurnCitationRecord:
    return ChatTurnCitationRecord(
        employee_id=row[0],
        task_id=row[1],
        ref_type=row[2],
        ref_id=row[3],
        position=int(row[4]),
        created_at=ensure_utc_datetime(row[5]),  # type: ignore[arg-type]
    )


class ExternalReferenceRepository:
    """他人引用专区指针表仓储（严禁存储正文、文件名或标题快照）。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def upsert(
        self,
        *,
        employee_id: str,
        ref_type: ReferenceType,
        ref_id: str,
        source: ReferenceSource,
    ) -> None:
        rtype = _validate_ref_type(ref_type)
        rsource = _validate_ref_source(source)
        rid = ensure_uuid_v4(ref_id, field_name="ref_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                "INSERT INTO wisp_external_references "
                "(employee_id, ref_type, ref_id, source, created_at, last_referenced_at) "
                "VALUES (%s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6)) AS new_ref "
                "ON DUPLICATE KEY UPDATE source = new_ref.source, last_referenced_at = UTC_TIMESTAMP(6)",
                (employee_id, rtype, rid, rsource),
            )

    async def delete(
        self,
        *,
        employee_id: str,
        ref_type: ReferenceType,
        ref_id: str,
    ) -> bool:
        rtype = _validate_ref_type(ref_type)
        rid = ensure_uuid_v4(ref_id, field_name="ref_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                "DELETE FROM wisp_external_references "
                "WHERE employee_id = %s AND ref_type = %s AND ref_id = %s",
                (employee_id, rtype, rid),
            )
            return cur.rowcount > 0

    async def delete_many(
        self,
        *,
        employee_id: str,
        keys: Sequence[tuple[ReferenceType, str]],
    ) -> int:
        if not keys:
            return 0
        deduped = list(dict.fromkeys((_validate_ref_type(t), ensure_uuid_v4(i, field_name="ref_id")) for t, i in keys))
        deleted = 0
        async with self.db.transaction() as cur:
            for start in range(0, len(deduped), 200):
                chunk = deduped[start : start + 200]
                clauses = " OR ".join(["(ref_type = %s AND ref_id = %s)"] * len(chunk))
                params: list[Any] = [employee_id]
                for rtype, rid in chunk:
                    params.extend((rtype, rid))
                await cur.execute(
                    f"DELETE FROM wisp_external_references WHERE employee_id = %s AND ({clauses})",
                    tuple(params),
                )
                deleted += int(cur.rowcount or 0)
        return deleted

    async def list_for_owner(
        self,
        *,
        employee_id: str,
        ref_type: ReferenceType | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> list[ExternalReferenceRecord]:
        safe_limit = max(1, min(int(limit), 500))
        safe_offset = max(0, int(offset))
        sql = [
            "SELECT employee_id, ref_type, ref_id, source, created_at, last_referenced_at",
            "FROM wisp_external_references",
            "WHERE employee_id = %s",
        ]
        params: list[Any] = [employee_id]
        if ref_type is not None:
            sql.append("AND ref_type = %s")
            params.append(_validate_ref_type(ref_type))
        sql.append("ORDER BY last_referenced_at DESC, ref_type ASC, ref_id ASC LIMIT %s OFFSET %s")
        params.extend((safe_limit, safe_offset))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_ext_ref(row) for row in rows]


class ChatTurnCitationRepository:
    """历史对话轮次引用指针表仓储（严禁存储正文或标题快照）。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def record_for_turn(
        self,
        *,
        employee_id: str,
        task_id: str,
        citations: Sequence[tuple[ReferenceType, str]],
    ) -> None:
        if not citations or not task_id:
            return
        deduped = list(
            dict.fromkeys((_validate_ref_type(t), ensure_uuid_v4(i, field_name="ref_id")) for t, i in citations)
        )
        async with self.db.transaction() as cur:
            await cur.execute(
                "SELECT COALESCE(MAX(position) + 1, 0) FROM wisp_chat_turn_citations "
                "WHERE employee_id = %s AND task_id = %s FOR UPDATE",
                (employee_id, task_id),
            )
            pos = int((await cur.fetchone())[0])
            for rtype, rid in deduped:
                await cur.execute(
                    "INSERT IGNORE INTO wisp_chat_turn_citations "
                    "(employee_id, task_id, ref_type, ref_id, position, created_at) "
                    "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(6))",
                    (employee_id, task_id, rtype, rid, pos),
                )
                if cur.rowcount > 0:
                    pos += 1

    async def list_for_tasks(
        self,
        *,
        employee_id: str,
        task_ids: Sequence[str],
    ) -> dict[str, list[ChatTurnCitationRecord]]:
        unique_tasks = list(dict.fromkeys(t for t in task_ids if t))
        if not unique_tasks:
            return {}
        result: dict[str, list[ChatTurnCitationRecord]] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for start in range(0, len(unique_tasks), 500):
                    chunk = unique_tasks[start : start + 500]
                    placeholders = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        "SELECT employee_id, task_id, ref_type, ref_id, position, created_at "
                        "FROM wisp_chat_turn_citations "
                        f"WHERE employee_id = %s AND task_id IN ({placeholders}) "
                        "ORDER BY task_id ASC, position ASC",
                        (employee_id, *chunk),
                    )
                    for row in await cur.fetchall():
                        rec = _row_to_turn_citation(row)
                        result.setdefault(rec.task_id, []).append(rec)
        return result
