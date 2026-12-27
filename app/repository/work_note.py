"""wisp_work_notes 异步仓储：幂等写入、纠偏链、逻辑撤回、乐观锁与事务锁校验。"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from asyncmy.errors import IntegrityError

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    CorrectWorkNoteResult,
    CreateWorkNoteResult,
    NotFoundError,
    NoteVisibility,
    PolicyViolationError,
    VALID_NOTE_VISIBILITIES,
    WithdrawResult,
    WorkNoteRecord,
    dump_json_list,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
    parse_json_list,
)

_NOTE_COLUMNS = (
    "note_id, employee_id, source_task_id, source_message_id, idempotency_key, "
    "category, content, tags_json, visibility, supersedes_note_id, withdrawn_at, "
    "version, created_at, updated_at"
)


def _row_to_note(row: Sequence[Any]) -> WorkNoteRecord:
    return WorkNoteRecord(
        note_id=row[0],
        employee_id=row[1],
        source_task_id=row[2],
        source_message_id=row[3],
        idempotency_key=row[4],
        category=row[5],
        content=row[6],
        tags=parse_json_list(row[7]),
        visibility=row[8],
        supersedes_note_id=row[9],
        withdrawn_at=ensure_utc_datetime(row[10]),
        version=int(row[11]),
        created_at=ensure_utc_datetime(row[12]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[13]),  # type: ignore[arg-type]
    )


class WorkNoteRepository:
    """个人工作要点与方案 A 共享池仓储。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def create_idempotent(
        self,
        *,
        owner_employee_id: str,
        idempotency_key: str,
        category: str,
        content: str,
        tags: Sequence[str] = (),
        visibility: NoteVisibility = "private",
        source_task_id: str | None = None,
        source_message_id: str | None = None,
        note_id: str | None = None,
    ) -> CreateWorkNoteResult:
        if visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        if not content.strip():
            raise ValueError("笔记正文不能为空")
        if not idempotency_key.strip():
            raise ValueError("idempotency_key 不能为空")
        nid = ensure_uuid_v4(note_id, field_name="note_id") if note_id else new_uuid_v4()
        try:
            async with self.db.transaction() as cur:
                await cur.execute(
                    f"INSERT INTO wisp_work_notes ({_NOTE_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, 1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (
                        nid,
                        owner_employee_id,
                        source_task_id,
                        source_message_id,
                        idempotency_key,
                        category,
                        content,
                        dump_json_list(list(tags)),
                        visibility,
                    ),
                )
                await cur.execute(
                    f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes WHERE note_id = %s",
                    (nid,),
                )
                row = await cur.fetchone()
            assert row is not None
            return CreateWorkNoteResult(note=_row_to_note(row), deduplicated=False)
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                # 幂等键冲突时回查归属本人的已提交记录，确保不重复落账。
                async with self.db.connection() as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(
                            f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes "
                            "WHERE employee_id = %s AND idempotency_key = %s",
                            (owner_employee_id, idempotency_key),
                        )
                        existing = await cur.fetchone()
                if existing is not None:
                    return CreateWorkNoteResult(note=_row_to_note(existing), deduplicated=True)
            raise

    async def get_for_owner(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        include_withdrawn: bool = False,
    ) -> WorkNoteRecord | None:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        sql = f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes WHERE note_id = %s AND employee_id = %s"
        if not include_withdrawn:
            sql += " AND withdrawn_at IS NULL"
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (nid, owner_employee_id))
                row = await cur.fetchone()
        return _row_to_note(row) if row else None

    async def list_for_owner(
        self,
        *,
        owner_employee_id: str,
        visibility: NoteVisibility | None = None,
        category: str | None = None,
        query: str | None = None,
        since_utc: datetime | None = None,
        until_utc: datetime | None = None,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        """仅召回本人未撤回记录。"""
        if visibility is not None and visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        if since_utc and until_utc and since_utc > until_utc:
            raise ValueError("since_utc 不能晚于 until_utc")
        safe_limit = max(1, min(int(limit), 200))
        sql = [
            f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes",
            "WHERE employee_id = %s AND withdrawn_at IS NULL",
        ]
        params: list[Any] = [owner_employee_id]
        if visibility is not None:
            sql.append("AND visibility = %s")
            params.append(visibility)
        if category:
            sql.append("AND category = %s")
            params.append(category)
        if query and query.strip():
            pattern = f"%{query.strip()}%"
            sql.append("AND (content LIKE %s OR CAST(tags_json AS CHAR) LIKE %s)")
            params.extend([pattern, pattern])
        if since_utc is not None:
            sql.append("AND updated_at >= %s")
            params.append(ensure_utc_datetime(since_utc).replace(tzinfo=None))  # type: ignore[union-attr]
        if until_utc is not None:
            sql.append("AND updated_at <= %s")
            params.append(ensure_utc_datetime(until_utc).replace(tzinfo=None))  # type: ignore[union-attr]
        sql.append("ORDER BY updated_at DESC, note_id DESC LIMIT %s")
        params.append(safe_limit)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_note(row) for row in rows]

    async def update_visibility(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        visibility: NoteVisibility,
        expected_version: int,
    ) -> WorkNoteRecord:
        """切换 private/shareable，严格执行乐观锁校验。"""
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes "
                "WHERE note_id = %s AND employee_id = %s FOR UPDATE",
                (nid, owner_employee_id),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
            if current[10] is not None:
                raise PolicyViolationError("note_withdrawn", "笔记已撤回，禁止切换可见性。")
            await cur.execute(
                "UPDATE wisp_work_notes SET visibility = %s, version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE note_id = %s AND employee_id = %s AND version = %s AND withdrawn_at IS NULL",
                (visibility, nid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(
                f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes WHERE note_id = %s",
                (nid,),
            )
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_note(updated)

    async def correct(
        self,
        *,
        owner_employee_id: str,
        target_note_id: str,
        expected_version: int,
        corrected_content: str,
        idempotency_key: str,
        visibility: NoteVisibility | None = None,
        category: str | None = None,
        tags: Sequence[str] | None = None,
        source_task_id: str | None = None,
        source_message_id: str | None = None,
    ) -> CorrectWorkNoteResult:
        """单事务纠偏：撤回旧记录并新增携带 supersedes_note_id 的新记录，保留历史。"""
        tid = ensure_uuid_v4(target_note_id, field_name="target_note_id")
        if not corrected_content.strip():
            raise ValueError("纠偏正文不能为空")
        if visibility is not None and visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        new_nid = new_uuid_v4()
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes "
                "WHERE note_id = %s AND employee_id = %s FOR UPDATE",
                (tid, owner_employee_id),
            )
            old_row = await cur.fetchone()
            if old_row is None:
                raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
            if old_row[10] is not None:
                raise PolicyViolationError("note_withdrawn", "目标笔记已撤回，无法继续纠偏。")
            if int(old_row[11]) != expected_version:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(
                "UPDATE wisp_work_notes SET withdrawn_at = UTC_TIMESTAMP(6), version = version + 1, "
                "updated_at = UTC_TIMESTAMP(6) "
                "WHERE note_id = %s AND employee_id = %s AND version = %s AND withdrawn_at IS NULL",
                (tid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            new_visibility = visibility if visibility is not None else old_row[8]
            new_category = category if category is not None else old_row[5]
            new_tags = list(tags) if tags is not None else list(parse_json_list(old_row[7]))
            await cur.execute(
                f"INSERT INTO wisp_work_notes ({_NOTE_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, 1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                (
                    new_nid,
                    owner_employee_id,
                    source_task_id,
                    source_message_id,
                    idempotency_key,
                    new_category,
                    corrected_content,
                    dump_json_list(new_tags),
                    new_visibility,
                    tid,
                ),
            )
            await cur.execute(f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes WHERE note_id = %s", (tid,))
            prev_updated = await cur.fetchone()
            await cur.execute(f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes WHERE note_id = %s", (new_nid,))
            new_created = await cur.fetchone()
        assert prev_updated is not None and new_created is not None
        return CorrectWorkNoteResult(
            previous_note=_row_to_note(prev_updated),
            new_note=_row_to_note(new_created),
        )

    async def withdraw(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
    ) -> WithdrawResult:
        """逻辑撤回（重复撤回幂等返回 no_change=True，未撤回时校验乐观锁）。"""
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes "
                "WHERE note_id = %s AND employee_id = %s FOR UPDATE",
                (nid, owner_employee_id),
            )
            row = await cur.fetchone()
            if row is None:
                raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
            if row[10] is not None:
                return WithdrawResult(
                    record_id=row[0],
                    withdrawn_at=ensure_utc_datetime(row[10]),  # type: ignore[arg-type]
                    version=int(row[11]),
                    no_change=True,
                )
            if int(row[11]) != expected_version:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(
                "UPDATE wisp_work_notes SET withdrawn_at = UTC_TIMESTAMP(6), version = version + 1, "
                "updated_at = UTC_TIMESTAMP(6) "
                "WHERE note_id = %s AND employee_id = %s AND version = %s AND withdrawn_at IS NULL",
                (nid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(
                "SELECT note_id, withdrawn_at, version FROM wisp_work_notes WHERE note_id = %s",
                (nid,),
            )
            updated = await cur.fetchone()
        assert updated is not None
        return WithdrawResult(
            record_id=updated[0],
            withdrawn_at=ensure_utc_datetime(updated[1]),  # type: ignore[arg-type]
            version=int(updated[2]),
            no_change=False,
        )

    @staticmethod
    async def lock_shareable_notes_in_tx(
        cur: Any,
        *,
        owner_employee_id: str,
        note_ids: Sequence[str],
    ) -> list[str]:
        """在调用方事务内按 note_id ASC 加锁当前读校验方案 A 引用笔记，持锁直至 COMMIT。"""
        if not note_ids:
            raise PolicyViolationError("cited_note_ids_empty", "直答必须引用至少一条可共享且未撤回的工作笔记。")
        sorted_unique = sorted({ensure_uuid_v4(nid, field_name="cited_note_id") for nid in note_ids})
        placeholders = ",".join(["%s"] * len(sorted_unique))
        await cur.execute(
            f"SELECT note_id, visibility, withdrawn_at FROM wisp_work_notes "
            f"WHERE employee_id = %s AND note_id IN ({placeholders}) "
            "ORDER BY note_id ASC FOR UPDATE",
            (owner_employee_id, *sorted_unique),
        )
        rows = await cur.fetchall()
        if len(rows) != len(sorted_unique):
            raise PolicyViolationError("cited_note_invalid", "存在无效或非本人归属的引用笔记，已拒绝直答。")
        for row in rows:
            if row[1] != "shareable" or row[2] is not None:
                raise PolicyViolationError("cited_note_not_shareable", "存在私密或已撤回的引用笔记，已拒绝直答。")
        return sorted_unique
