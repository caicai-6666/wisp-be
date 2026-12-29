"""wisp_work_notes 轻索引异步仓储：路径唯一约束、幂等写入、乐观锁、事务前回调与逻辑撤回。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any

from asyncmy.errors import IntegrityError

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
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

# 写列与不含生成列 active_path 的查询列（19 列，严禁在 INSERT/UPDATE 中列举 STORED 生成列 active_path）。
_NOTE_COLUMNS = (
    "note_id, employee_id, source_task_id, source_message_id, idempotency_key, "
    "category, relative_path, title, description, sha256, size_bytes, line_count, "
    "tags_json, visibility, supersedes_note_id, withdrawn_at, "
    "version, created_at, updated_at"
)
_NOTE_SELECT = (
    "SELECT n.note_id, n.employee_id, n.source_task_id, n.source_message_id, n.idempotency_key, "
    "n.category, n.relative_path, n.title, n.description, n.sha256, n.size_bytes, n.line_count, "
    "n.tags_json, n.visibility, n.supersedes_note_id, n.withdrawn_at, "
    "n.version, n.created_at, n.updated_at, COALESCE(e.display_name, ''), COALESCE(e.department, '') "
    "FROM wisp_work_notes n "
    "LEFT JOIN wisp_employees e ON e.employee_id = n.employee_id"
)

BeforeCommitHook = Callable[[], Awaitable[None]]


def _escape_like(keyword: str) -> str:
    return keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _dir_prefix_like_pattern(dir_prefix: str) -> str:
    cleaned = dir_prefix.strip().lstrip("/")
    if not cleaned.endswith("/"):
        cleaned += "/"
    return f"{_escape_like(cleaned)}%"


def _meta_query_clause() -> str:
    return (
        "(LOWER(n.relative_path) LIKE %s ESCAPE '\\\\' "
        "OR LOWER(n.title) LIKE %s ESCAPE '\\\\' "
        "OR LOWER(n.description) LIKE %s ESCAPE '\\\\' "
        "OR EXISTS ("
        "SELECT 1 FROM JSON_TABLE(COALESCE(n.tags_json, JSON_ARRAY()), '$[*]' "
        "COLUMNS (tag VARCHAR(128) PATH '$')) AS jtag "
        "WHERE LOWER(jtag.tag) LIKE %s ESCAPE '\\\\'"
        "))"
    )


def _integrity_error_message(exc: IntegrityError) -> str:
    return str(exc.args[1]) if len(exc.args) >= 2 else ""


def _row_to_note(row: Sequence[Any]) -> WorkNoteRecord:
    has_owner = len(row) >= 21
    return WorkNoteRecord(
        note_id=row[0],
        employee_id=row[1],
        source_task_id=row[2],
        source_message_id=row[3],
        idempotency_key=row[4],
        category=row[5],
        relative_path=row[6],
        title=str(row[7] or ""),
        description=str(row[8] or ""),
        sha256=str(row[9] or ""),
        size_bytes=int(row[10] or 0),
        line_count=int(row[11] or 0),
        tags=parse_json_list(row[12]),
        visibility=row[13],
        supersedes_note_id=row[14],
        withdrawn_at=ensure_utc_datetime(row[15]),
        version=int(row[16]),
        created_at=ensure_utc_datetime(row[17]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[18]),  # type: ignore[arg-type]
        owner_display_name=str(row[19] or "") if has_owner else "",
        owner_department=str(row[20] or "") if has_owner else "",
        content="",
    )


class WorkNoteRepository:
    """个人工作笔记文件系统轻索引与方案 A 共享池仓储。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def get_by_idempotency_key(
        self,
        *,
        owner_employee_id: str,
        idempotency_key: str,
    ) -> WorkNoteRecord | None:
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"{_NOTE_SELECT} WHERE n.employee_id = %s AND n.idempotency_key = %s",
                    (owner_employee_id, idempotency_key),
                )
                row = await cur.fetchone()
        return _row_to_note(row) if row else None

    async def count_active_for_owner(self, owner_employee_id: str) -> int:
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT COUNT(*) FROM wisp_work_notes WHERE employee_id = %s AND withdrawn_at IS NULL",
                    (owner_employee_id,),
                )
                row = await cur.fetchone()
        return int(row[0]) if row else 0

    async def create_idempotent(
        self,
        *,
        owner_employee_id: str,
        idempotency_key: str,
        category: str,
        relative_path: str,
        title: str = "",
        description: str = "",
        sha256: str = "",
        size_bytes: int = 0,
        line_count: int = 0,
        tags: Sequence[str] = (),
        visibility: NoteVisibility = "private",
        source_task_id: str | None = None,
        source_message_id: str | None = None,
        note_id: str | None = None,
        max_files_per_employee: int | None = None,
        before_commit: BeforeCommitHook | None = None,
    ) -> CreateWorkNoteResult:
        if visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        if not relative_path.strip():
            raise ValueError("relative_path 不能为空")
        if not idempotency_key.strip():
            raise ValueError("idempotency_key 不能为空")
        if max_files_per_employee is not None and int(max_files_per_employee) < 1:
            raise ValueError("max_files_per_employee 必须为正整数")
        nid = ensure_uuid_v4(note_id, field_name="note_id") if note_id else new_uuid_v4()

        # 先查幂等键，已提交的重复请求直接返回，不触碰限额锁或磁盘回调。
        existing_note = await self.get_by_idempotency_key(
            owner_employee_id=owner_employee_id,
            idempotency_key=idempotency_key,
        )
        if existing_note is not None:
            return CreateWorkNoteResult(note=existing_note, deduplicated=True)

        try:
            async with self.db.transaction() as cur:
                if max_files_per_employee is not None:
                    # 锁员工主行串行化并发创建计数，避免空表范围间隙锁死锁。
                    await cur.execute(
                        "SELECT employee_id FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                        (owner_employee_id,),
                    )
                    await cur.fetchone()
                # 持锁后再核验一次幂等键，保证并发重复请求优先幂等返回而非触发限额错误。
                await cur.execute(
                    f"{_NOTE_SELECT} WHERE n.employee_id = %s AND n.idempotency_key = %s",
                    (owner_employee_id, idempotency_key),
                )
                dup_row = await cur.fetchone()
                if dup_row is not None:
                    return CreateWorkNoteResult(note=_row_to_note(dup_row), deduplicated=True)

                if max_files_per_employee is not None:
                    await cur.execute(
                        "SELECT COUNT(*) FROM wisp_work_notes "
                        "WHERE employee_id = %s AND withdrawn_at IS NULL",
                        (owner_employee_id,),
                    )
                    cnt_row = await cur.fetchone()
                    active_count = int(cnt_row[0]) if cnt_row else 0
                    if active_count >= int(max_files_per_employee):
                        raise PolicyViolationError(
                            "work_note_limit_exceeded",
                            f"已达到个人工作笔记文件上限（{int(max_files_per_employee)} 份），请先整理或删除旧文件。",
                        )

                await cur.execute(
                    f"INSERT INTO wisp_work_notes ({_NOTE_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, 1, "
                    "UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (
                        nid,
                        owner_employee_id,
                        source_task_id,
                        source_message_id,
                        idempotency_key,
                        category,
                        relative_path,
                        title,
                        description,
                        sha256,
                        int(size_bytes),
                        int(line_count),
                        dump_json_list(list(tags)),
                        visibility,
                    ),
                )
                await cur.execute(f"{_NOTE_SELECT} WHERE n.note_id = %s", (nid,))
                row = await cur.fetchone()
                assert row is not None
                created = _row_to_note(row)
                if before_commit is not None:
                    await before_commit()
            return CreateWorkNoteResult(note=created, deduplicated=False)
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                existing = await self.get_by_idempotency_key(
                    owner_employee_id=owner_employee_id,
                    idempotency_key=idempotency_key,
                )
                if existing is not None:
                    return CreateWorkNoteResult(note=existing, deduplicated=True)
                msg = _integrity_error_message(exc)
                if "uq_work_notes_emp_active_path" in msg or "active_path" in msg:
                    raise ConflictError(
                        "note_path_exists",
                        "该路径下已存在未删除的工作笔记，请更换路径或改为编辑现有文件。",
                    ) from None
            raise

    async def get_by_path_for_owner(
        self,
        *,
        owner_employee_id: str,
        relative_path: str,
        include_withdrawn: bool = False,
    ) -> WorkNoteRecord | None:
        sql = f"{_NOTE_SELECT} WHERE n.employee_id = %s AND n.relative_path = %s"
        if not include_withdrawn:
            sql += " AND n.withdrawn_at IS NULL"
        sql += " ORDER BY (n.withdrawn_at IS NULL) DESC, n.updated_at DESC, n.note_id DESC LIMIT 1"
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (owner_employee_id, relative_path))
                row = await cur.fetchone()
        return _row_to_note(row) if row else None

    async def get_for_owner(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        include_withdrawn: bool = False,
    ) -> WorkNoteRecord | None:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        sql = f"{_NOTE_SELECT} WHERE n.note_id = %s AND n.employee_id = %s"
        if not include_withdrawn:
            sql += " AND n.withdrawn_at IS NULL"
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (nid, owner_employee_id))
                row = await cur.fetchone()
        return _row_to_note(row) if row else None

    async def get_accessible_for_reader(
        self,
        *,
        reader_employee_id: str,
        note_id: str,
    ) -> WorkNoteRecord | None:
        """实时读取权限校验：本人未撤回 OR 任意同事 visibility='shareable' 且未撤回。"""
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"{_NOTE_SELECT} "
                    "WHERE n.note_id = %s AND n.withdrawn_at IS NULL "
                    "AND (n.employee_id = %s OR n.visibility = 'shareable')",
                    (nid, reader_employee_id),
                )
                row = await cur.fetchone()
        return _row_to_note(row) if row else None

    async def list_accessible_by_ids(
        self,
        *,
        reader_employee_id: str,
        note_ids: Sequence[str],
        others_only: bool = False,
    ) -> dict[str, WorkNoteRecord]:
        """按 UUID v4 集合批量实时回查可访问的未撤回笔记（others_only=True 时仅返他人公开笔记）。"""
        unique_ids = sorted(dict.fromkeys(ensure_uuid_v4(nid, field_name="note_id") for nid in note_ids))
        if not unique_ids:
            return {}
        scope_sql = (
            "AND n.employee_id <> %s AND n.visibility = 'shareable'"
            if others_only
            else "AND (n.employee_id = %s OR n.visibility = 'shareable')"
        )
        result: dict[str, WorkNoteRecord] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for start in range(0, len(unique_ids), 500):
                    chunk = unique_ids[start : start + 500]
                    placeholders = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        f"{_NOTE_SELECT} "
                        f"WHERE n.note_id IN ({placeholders}) AND n.withdrawn_at IS NULL {scope_sql}",
                        (*chunk, reader_employee_id),
                    )
                    for row in await cur.fetchall():
                        note = _row_to_note(row)
                        result[note.note_id] = note
        return result

    async def list_public(
        self,
        *,
        query: str | None = None,
        owner_name: str | None = None,
        owner_employee_id: str | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        before_updated_at: datetime | None = None,
        before_note_id: str | None = None,
        limit: int = 30,
    ) -> list[WorkNoteRecord]:
        """全公司公开工作笔记轻索引检索：强制 visibility='shareable' AND withdrawn_at IS NULL。"""
        has_cursor_ts = before_updated_at is not None
        has_cursor_id = before_note_id is not None and bool(before_note_id.strip())
        if has_cursor_ts != has_cursor_id:
            raise ValueError("before_updated_at 与 before_note_id 必须成对提供")
        safe_limit = max(1, min(int(limit), 100))
        conditions = ["n.visibility = 'shareable'", "n.withdrawn_at IS NULL"]
        params: list[Any] = []
        if has_cursor_ts and has_cursor_id:
            cursor_ts = ensure_utc_datetime(before_updated_at).replace(tzinfo=None)  # type: ignore[union-attr]
            cursor_id = before_note_id.strip()  # type: ignore[union-attr]
            conditions.append("(n.updated_at < %s OR (n.updated_at = %s AND n.note_id < %s))")
            params.extend((cursor_ts, cursor_ts, cursor_id))
        if dir_prefix is not None and dir_prefix.strip():
            conditions.append("n.relative_path LIKE %s ESCAPE '\\\\'")
            params.append(_dir_prefix_like_pattern(dir_prefix))
        if query is not None and query.strip():
            pattern = f"%{_escape_like(query.strip().lower())}%"
            conditions.append(_meta_query_clause())
            params.extend((pattern, pattern, pattern, pattern))
        if owner_employee_id is not None and owner_employee_id.strip():
            conditions.append("n.employee_id = %s")
            params.append(owner_employee_id.strip())
        if category is not None and category.strip():
            conditions.append("n.category = %s")
            params.append(category.strip())
        if owner_name is not None and owner_name.strip():
            name_pattern = f"%{_escape_like(owner_name.strip().lower())}%"
            conditions.append(
                "(LOWER(COALESCE(e.display_name, '')) LIKE %s ESCAPE '\\\\' "
                "OR EXISTS ("
                "SELECT 1 FROM JSON_TABLE(COALESCE(e.aliases_json, JSON_ARRAY()), '$[*]' "
                "COLUMNS (alias VARCHAR(128) PATH '$')) AS jt "
                "WHERE LOWER(jt.alias) LIKE %s ESCAPE '\\\\'"
                "))"
            )
            params.extend((name_pattern, name_pattern))
        params.append(safe_limit)
        sql = (
            f"{_NOTE_SELECT} "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY n.updated_at DESC, n.note_id DESC LIMIT %s"
        )
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, tuple(params))
                rows = await cur.fetchall()
        return [_row_to_note(row) for row in rows]

    async def list_for_owner(
        self,
        *,
        owner_employee_id: str,
        visibility: NoteVisibility | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        query: str | None = None,
        since_utc: datetime | None = None,
        until_utc: datetime | None = None,
        before_updated_at: datetime | None = None,
        before_note_id: str | None = None,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        """仅召回本人未撤回轻索引记录。"""
        if visibility is not None and visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        if since_utc and until_utc and since_utc > until_utc:
            raise ValueError("since_utc 不能晚于 until_utc")
        has_cursor_ts = before_updated_at is not None
        has_cursor_id = before_note_id is not None and bool(before_note_id.strip())
        if has_cursor_ts != has_cursor_id:
            raise ValueError("before_updated_at 与 before_note_id 必须成对提供")
        safe_limit = max(1, min(int(limit), 200))
        conditions = ["n.employee_id = %s", "n.withdrawn_at IS NULL"]
        params: list[Any] = [owner_employee_id]
        if has_cursor_ts and has_cursor_id:
            cursor_ts = ensure_utc_datetime(before_updated_at).replace(tzinfo=None)  # type: ignore[union-attr]
            cursor_id = before_note_id.strip()  # type: ignore[union-attr]
            conditions.append("(n.updated_at < %s OR (n.updated_at = %s AND n.note_id < %s))")
            params.extend((cursor_ts, cursor_ts, cursor_id))
        if visibility is not None:
            conditions.append("n.visibility = %s")
            params.append(visibility)
        if category and category.strip():
            conditions.append("n.category = %s")
            params.append(category.strip())
        if dir_prefix is not None and dir_prefix.strip():
            conditions.append("n.relative_path LIKE %s ESCAPE '\\\\'")
            params.append(_dir_prefix_like_pattern(dir_prefix))
        if query and query.strip():
            pattern = f"%{_escape_like(query.strip().lower())}%"
            conditions.append(_meta_query_clause())
            params.extend((pattern, pattern, pattern, pattern))
        if since_utc is not None:
            conditions.append("n.updated_at >= %s")
            params.append(ensure_utc_datetime(since_utc).replace(tzinfo=None))  # type: ignore[union-attr]
        if until_utc is not None:
            conditions.append("n.updated_at <= %s")
            params.append(ensure_utc_datetime(until_utc).replace(tzinfo=None))  # type: ignore[union-attr]
        params.append(safe_limit)
        sql = (
            f"{_NOTE_SELECT} "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY n.updated_at DESC, n.note_id DESC LIMIT %s"
        )
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, tuple(params))
                rows = await cur.fetchall()
        return [_row_to_note(row) for row in rows]

    async def list_all_private_for_owner(
        self,
        *,
        owner_employee_id: str,
    ) -> list[WorkNoteRecord]:
        """全量查询本人未撤回私密工作笔记轻索引（无 LIMIT 截断，严禁触碰他人笔记）。"""
        if not isinstance(owner_employee_id, str) or not owner_employee_id.strip():
            raise ValueError("owner_employee_id 不能为空")
        sql = (
            f"{_NOTE_SELECT} "
            "WHERE n.employee_id = %s AND n.visibility = 'private' AND n.withdrawn_at IS NULL "
            "ORDER BY n.created_at ASC, n.note_id ASC"
        )
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (owner_employee_id,))
                rows = await cur.fetchall()
        return [_row_to_note(row) for row in rows]

    async def list_for_employee_background(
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
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        """后台/冻结分身只读：查询指定员工全量 private+shareable 轻索引笔记。"""
        if not employee_id or not employee_id.strip():
            raise ValueError("employee_id 不能为空")
        if since and until and since > until:
            raise ValueError("since 不能晚于 until")
        safe_limit = max(1, min(int(limit), 200))
        conditions = ["n.employee_id = %s"]
        params: list[Any] = [employee_id]
        if not include_withdrawn:
            conditions.append("n.withdrawn_at IS NULL")
        if category and category.strip():
            conditions.append("n.category = %s")
            params.append(category.strip())
        if dir_prefix is not None and dir_prefix.strip():
            conditions.append("n.relative_path LIKE %s ESCAPE '\\\\'")
            params.append(_dir_prefix_like_pattern(dir_prefix))
        if query and query.strip():
            pattern = f"%{_escape_like(query.strip().lower())}%"
            conditions.append(_meta_query_clause())
            params.extend((pattern, pattern, pattern, pattern))
        if since is not None:
            conditions.append("n.created_at >= %s")
            params.append(ensure_utc_datetime(since).replace(tzinfo=None))  # type: ignore[union-attr]
        if until is not None:
            conditions.append("n.created_at <= %s")
            params.append(ensure_utc_datetime(until).replace(tzinfo=None))  # type: ignore[union-attr]
        if max_updated_at is not None:
            conditions.append("n.updated_at <= %s")
            params.append(ensure_utc_datetime(max_updated_at).replace(tzinfo=None))  # type: ignore[union-attr]
        params.append(safe_limit)
        sql = (
            f"{_NOTE_SELECT} "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY n.created_at DESC, n.note_id DESC LIMIT %s"
        )
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, tuple(params))
                rows = await cur.fetchall()
        return [_row_to_note(row) for row in rows]

    async def update_content_and_meta(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
        title: str | None = None,
        description: str | None = None,
        category: str | None = None,
        tags: Sequence[str] | None = None,
        visibility: NoteVisibility | None = None,
        sha256: str | None = None,
        size_bytes: int | None = None,
        line_count: int | None = None,
        before_commit: BeforeCommitHook | None = None,
    ) -> WorkNoteRecord:
        """活文档原地更新正文摘要与元数据（FOR UPDATE + 乐观锁 + 事务前回调）。"""
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if visibility is not None and visibility not in VALID_NOTE_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        set_clauses: list[str] = []
        set_params: list[Any] = []
        if title is not None:
            set_clauses.append("title = %s")
            set_params.append(title)
        if description is not None:
            set_clauses.append("description = %s")
            set_params.append(description)
        if category is not None:
            set_clauses.append("category = %s")
            set_params.append(category)
        if tags is not None:
            set_clauses.append("tags_json = %s")
            set_params.append(dump_json_list(list(tags)))
        if visibility is not None:
            set_clauses.append("visibility = %s")
            set_params.append(visibility)
        if sha256 is not None:
            set_clauses.append("sha256 = %s")
            set_params.append(sha256)
        if size_bytes is not None:
            set_clauses.append("size_bytes = %s")
            set_params.append(int(size_bytes))
        if line_count is not None:
            set_clauses.append("line_count = %s")
            set_params.append(int(line_count))
        set_clauses.extend(("version = version + 1", "updated_at = UTC_TIMESTAMP(6)"))

        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes "
                "WHERE note_id = %s AND employee_id = %s FOR UPDATE",
                (nid, owner_employee_id),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
            if current[15] is not None:
                raise PolicyViolationError("note_withdrawn", "笔记已撤回，无法继续编辑。")
            if int(current[16]) != expected_version:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(
                f"UPDATE wisp_work_notes SET {', '.join(set_clauses)} "
                "WHERE note_id = %s AND employee_id = %s AND version = %s AND withdrawn_at IS NULL",
                (*set_params, nid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(f"{_NOTE_SELECT} WHERE n.note_id = %s", (nid,))
            updated = await cur.fetchone()
            assert updated is not None
            record = _row_to_note(updated)
            if before_commit is not None:
                await before_commit()
        return record

    async def move_path(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
        new_relative_path: str,
        before_commit: BeforeCommitHook | None = None,
    ) -> WorkNoteRecord:
        """移动或重命名工作笔记（保持 note_id 不变，FOR UPDATE + 乐观锁 + 唯一路径冲突映射）。"""
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if not new_relative_path.strip():
            raise ValueError("new_relative_path 不能为空")
        try:
            async with self.db.transaction() as cur:
                await cur.execute(
                    f"SELECT {_NOTE_COLUMNS} FROM wisp_work_notes "
                    "WHERE note_id = %s AND employee_id = %s FOR UPDATE",
                    (nid, owner_employee_id),
                )
                current = await cur.fetchone()
                if current is None:
                    raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
                if current[15] is not None:
                    raise PolicyViolationError("note_withdrawn", "笔记已撤回，无法移动。")
                if int(current[16]) != expected_version:
                    raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
                await cur.execute(
                    "UPDATE wisp_work_notes SET relative_path = %s, version = version + 1, "
                    "updated_at = UTC_TIMESTAMP(6) "
                    "WHERE note_id = %s AND employee_id = %s AND version = %s AND withdrawn_at IS NULL",
                    (new_relative_path, nid, owner_employee_id, expected_version),
                )
                if cur.rowcount != 1:
                    raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
                await cur.execute(f"{_NOTE_SELECT} WHERE n.note_id = %s", (nid,))
                updated = await cur.fetchone()
                assert updated is not None
                record = _row_to_note(updated)
                if before_commit is not None:
                    await before_commit()
            return record
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                msg = _integrity_error_message(exc)
                if "uq_work_notes_emp_active_path" in msg or "active_path" in msg:
                    raise ConflictError(
                        "note_path_exists",
                        "目标路径已存在未删除的工作笔记，无法覆盖移动。",
                    ) from None
            raise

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
            if current[15] is not None:
                raise PolicyViolationError("note_withdrawn", "笔记已撤回，禁止切换可见性。")
            if int(current[16]) != expected_version:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(
                "UPDATE wisp_work_notes SET visibility = %s, version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE note_id = %s AND employee_id = %s AND version = %s AND withdrawn_at IS NULL",
                (visibility, nid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
            await cur.execute(f"{_NOTE_SELECT} WHERE n.note_id = %s", (nid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_note(updated)

    async def withdraw(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
        before_commit: BeforeCommitHook | None = None,
    ) -> WithdrawResult:
        """逻辑撤回墓碑（重复撤回幂等返回 no_change=True；withdrawn_at 非空后生成列 active_path 自动置 NULL 释放路径）。"""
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
            if row[15] is not None:
                return WithdrawResult(
                    record_id=row[0],
                    withdrawn_at=ensure_utc_datetime(row[15]),  # type: ignore[arg-type]
                    version=int(row[16]),
                    no_change=True,
                )
            if int(row[16]) != expected_version:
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
            if before_commit is not None:
                await before_commit()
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

    async def list_by_ids_for_background(self, note_ids: Sequence[str]) -> dict[str, WorkNoteRecord]:
        """后台全域只读：按 UUID v4 列表分批读取工作笔记轻索引（含撤回态，供调用方核验凭据）。"""
        unique_ids = sorted(dict.fromkeys(ensure_uuid_v4(nid, field_name="note_id") for nid in note_ids))
        if not unique_ids:
            return {}
        result: dict[str, WorkNoteRecord] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for start in range(0, len(unique_ids), 500):
                    chunk = unique_ids[start : start + 500]
                    placeholders = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        f"{_NOTE_SELECT} WHERE n.note_id IN ({placeholders})",
                        tuple(chunk),
                    )
                    for row in await cur.fetchall():
                        note = _row_to_note(row)
                        result[note.note_id] = note
        return result
