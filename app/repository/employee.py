"""wisp_employees 异步仓储：花名册查询、在职模糊检索、唯一树映射与免打扰态。"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from asyncmy.errors import IntegrityError

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    EmployeeRecord,
    EmployeeStatus,
    NotFoundError,
    VALID_EMPLOYEE_STATUSES,
    dump_json_list,
    ensure_utc_datetime,
    parse_json_list,
)

_EMPLOYEE_COLUMNS = (
    "employee_id, display_name, aliases_json, department, title, "
    "auth_subject, wisp_tree_id, voice_dnd, status, created_at, updated_at"
)
_EMPLOYEE_INSERT_COLUMNS = (
    "employee_id, display_name, aliases_json, department, title, "
    "auth_subject, wisp_tree_id, voice_dnd, status, created_at, updated_at"
)


def _row_to_employee(row: Sequence[Any]) -> EmployeeRecord:
    return EmployeeRecord(
        employee_id=row[0],
        display_name=row[1],
        aliases=parse_json_list(row[2]),
        department=row[3],
        title=row[4],
        auth_subject=row[5],
        wisp_tree_id=row[6],
        voice_dnd=bool(row[7]),
        status=row[8],
        created_at=ensure_utc_datetime(row[9]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[10]),  # type: ignore[arg-type]
    )


def _escape_like(value: str) -> str:
    """转义 SQL LIKE 通配符，配合 ESCAPE '\\\\' 防止用户输入 %/_ 意外放大匹配。"""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _normalize_allowed_ids(allowed_ids: Sequence[str] | set[str] | frozenset[str] | None) -> list[str] | None:
    """归一化可选 ID 白名单；显式传入空集合时返回 [] 供调用方短路返回空结果。"""
    if allowed_ids is None:
        return None
    seen: list[str] = []
    seen_set: set[str] = set()
    for raw in allowed_ids:
        cleaned = str(raw).strip()
        if cleaned and cleaned not in seen_set:
            seen_set.add(cleaned)
            seen.append(cleaned)
    return seen


def _build_scope_where(
    *,
    include_inactive: bool,
    exclude_employee_id: str | None,
    allowed_chunk: Sequence[str] | None,
) -> tuple[list[str], list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if not include_inactive:
        clauses.append("status = 'active'")
    if exclude_employee_id and exclude_employee_id.strip():
        clauses.append("employee_id <> %s")
        params.append(exclude_employee_id.strip())
    if allowed_chunk is not None:
        placeholders = ",".join(["%s"] * len(allowed_chunk))
        clauses.append(f"employee_id IN ({placeholders})")
        params.extend(allowed_chunk)
    return clauses, params


def _chunked_allowed_ids(allowed_ids: list[str] | None, chunk_size: int = 500) -> list[list[str] | None]:
    if allowed_ids is None:
        return [None]
    return [allowed_ids[start : start + chunk_size] for start in range(0, len(allowed_ids), chunk_size)]


class EmployeeRepository:
    """单公司员工花名册仓储。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def create(
        self,
        *,
        employee_id: str,
        display_name: str,
        auth_subject: str,
        wisp_tree_id: str,
        aliases: Sequence[str] = (),
        department: str = "",
        title: str = "",
        voice_dnd: bool = False,
        status: EmployeeStatus = "active",
    ) -> EmployeeRecord:
        if status not in VALID_EMPLOYEE_STATUSES:
            raise ValueError(f"非法员工状态：{status}")
        try:
            async with self.db.transaction() as cur:
                await cur.execute(
                    f"INSERT INTO wisp_employees ({_EMPLOYEE_INSERT_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (
                        employee_id,
                        display_name,
                        dump_json_list(list(aliases)),
                        department,
                        title,
                        auth_subject,
                        wisp_tree_id,
                        1 if voice_dnd else 0,
                        status,
                    ),
                )
                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                    (employee_id,),
                )
                row = await cur.fetchone()
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                raise ConflictError("employee_conflict", "员工标识、认证主体或会话树已存在。") from exc
            raise
        assert row is not None
        return _row_to_employee(row)

    async def get_by_id(self, employee_id: str) -> EmployeeRecord | None:
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                    (employee_id,),
                )
                row = await cur.fetchone()
        return _row_to_employee(row) if row else None

    async def get_by_auth_subject(self, auth_subject: str) -> EmployeeRecord | None:
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE auth_subject = %s",
                    (auth_subject,),
                )
                row = await cur.fetchone()
        return _row_to_employee(row) if row else None

    async def get_by_wisp_tree_id(self, wisp_tree_id: str) -> EmployeeRecord | None:
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE wisp_tree_id = %s",
                    (wisp_tree_id,),
                )
                row = await cur.fetchone()
        return _row_to_employee(row) if row else None

    async def search_active_colleagues(
        self,
        *,
        query: str,
        exclude_employee_id: str | None = None,
        department: str | None = None,
        limit: int = 20,
    ) -> list[EmployeeRecord]:
        """仅检索在职员工（匹配姓名、别名 JSON、部门与岗位）。"""
        keyword = query.strip()
        if not keyword:
            raise ValueError("检索关键词不能为空")
        safe_limit = max(1, min(int(limit), 100))
        pattern = f"%{keyword}%"
        sql = [
            f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees",
            "WHERE status = 'active'",
            "AND (display_name LIKE %s OR department LIKE %s OR title LIKE %s OR CAST(aliases_json AS CHAR) LIKE %s)",
        ]
        params: list[Any] = [pattern, pattern, pattern, pattern]
        if department and department.strip():
            sql.append("AND department = %s")
            params.append(department.strip())
        if exclude_employee_id:
            sql.append("AND employee_id <> %s")
            params.append(exclude_employee_id)
        sql.append("ORDER BY display_name ASC, employee_id ASC LIMIT %s")
        params.append(safe_limit)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_employee(row) for row in rows]

    async def set_voice_dnd(self, *, owner_employee_id: str, voice_dnd: bool) -> EmployeeRecord:
        async with self.db.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_employees SET voice_dnd = %s, updated_at = UTC_TIMESTAMP(6) WHERE employee_id = %s",
                (1 if voice_dnd else 0, owner_employee_id),
            )
            if cur.rowcount == 0:
                raise NotFoundError("employee_not_found", "员工记录不存在。")
            await cur.execute(
                f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                (owner_employee_id,),
            )
            row = await cur.fetchone()
        assert row is not None
        return _row_to_employee(row)

    async def update_status(self, *, employee_id: str, status: EmployeeStatus) -> EmployeeRecord:
        if status not in VALID_EMPLOYEE_STATUSES:
            raise ValueError(f"非法员工状态：{status}")
        async with self.db.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_employees SET status = %s, updated_at = UTC_TIMESTAMP(6) WHERE employee_id = %s",
                (status, employee_id),
            )
            if cur.rowcount == 0:
                raise NotFoundError("employee_not_found", "员工记录不存在。")
            await cur.execute(
                f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                (employee_id,),
            )
            row = await cur.fetchone()
        assert row is not None
        return _row_to_employee(row)

    async def upsert_employee(
        self,
        *,
        employee_id: str,
        display_name: str,
        auth_subject: str,
        wisp_tree_id: str,
        aliases: Sequence[str] = (),
        department: str = "",
        title: str = "",
        status: EmployeeStatus = "active",
    ) -> EmployeeRecord:
        """供管理 CLI 幂等创建或更新员工记录（不修改 voice_dnd 个人偏好）。"""
        if status not in VALID_EMPLOYEE_STATUSES:
            raise ValueError(f"非法员工状态：{status}")
        try:
            async with self.db.transaction() as cur:
                await cur.execute(
                    "SELECT employee_id FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                    (employee_id,),
                )
                existing = await cur.fetchone()
                if existing is None:
                    await cur.execute(
                        f"INSERT INTO wisp_employees ({_EMPLOYEE_INSERT_COLUMNS}) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, 0, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                        (
                            employee_id,
                            display_name,
                            dump_json_list(list(aliases)),
                            department,
                            title,
                            auth_subject,
                            wisp_tree_id,
                            status,
                        ),
                    )
                else:
                    await cur.execute(
                        "UPDATE wisp_employees "
                        "SET display_name = %s, aliases_json = %s, department = %s, title = %s, "
                        "auth_subject = %s, wisp_tree_id = %s, status = %s, updated_at = UTC_TIMESTAMP(6) "
                        "WHERE employee_id = %s",
                        (
                            display_name,
                            dump_json_list(list(aliases)),
                            department,
                            title,
                            auth_subject,
                            wisp_tree_id,
                            status,
                            employee_id,
                        ),
                    )
                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                    (employee_id,),
                )
                row = await cur.fetchone()
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                raise ConflictError("employee_conflict", "认证主体或会话树已被其他员工占用。") from exc
            raise
        assert row is not None
        return _row_to_employee(row)

    async def list_by_ids(
        self,
        employee_ids: Sequence[str] | set[str] | frozenset[str],
        *,
        include_inactive: bool = True,
        exclude_employee_id: str | None = None,
    ) -> list[EmployeeRecord]:
        """按 ID 集合批量权威回读员工记录；空输入直接短路返回 []。"""
        norm = _normalize_allowed_ids(employee_ids)
        if not norm:
            return []
        collected: list[EmployeeRecord] = []
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for chunk in _chunked_allowed_ids(norm):
                    clauses, params = _build_scope_where(
                        include_inactive=include_inactive,
                        exclude_employee_id=exclude_employee_id,
                        allowed_chunk=chunk,
                    )
                    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                    await cur.execute(
                        f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees {where_sql}",
                        tuple(params),
                    )
                    collected.extend(_row_to_employee(row) for row in await cur.fetchall())
        collected.sort(key=lambda r: (r.display_name, r.employee_id))
        return collected

    async def list_active_public_identity_cards(
        self,
    ) -> list[tuple[str, str, tuple[str, ...]]]:
        """仅查询在职员工公开名片的最小 3 字段（employee_id, display_name, aliases_json）。"""
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT employee_id, display_name, aliases_json "
                    "FROM wisp_employees "
                    "WHERE status = 'active' "
                    "ORDER BY employee_id ASC"
                )
                rows = await cur.fetchall()
        return [
            (str(row[0] or ""), str(row[1] or ""), parse_json_list(row[2]))
            for row in rows
        ]

    async def list_employees(
        self,
        *,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        """列出当前作用域内员工记录（显式传空 allowed_ids 直接短路返回 []；limit=None 返回全量）。"""
        norm = _normalize_allowed_ids(allowed_ids)
        if norm is not None and not norm:
            return []
        if limit is not None:
            safe_limit: int | None = int(limit)
            if safe_limit < 1:
                raise ValueError("limit 必须为正整数")
        else:
            safe_limit = None
        collected: list[EmployeeRecord] = []
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for chunk in _chunked_allowed_ids(norm):
                    clauses, params = _build_scope_where(
                        include_inactive=include_inactive,
                        exclude_employee_id=exclude_employee_id,
                        allowed_chunk=chunk,
                    )
                    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                    sql = f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees {where_sql} ORDER BY display_name ASC, employee_id ASC"
                    if safe_limit is not None and chunk is None:
                        sql += " LIMIT %s"
                        params.append(safe_limit)
                    await cur.execute(sql, tuple(params))
                    collected.extend(_row_to_employee(row) for row in await cur.fetchall())
        if norm is not None:
            collected.sort(key=lambda r: (r.display_name, r.employee_id))
        return collected[:safe_limit] if safe_limit is not None else collected

    async def list_departments(
        self,
        *,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
    ) -> list[tuple[str, int]]:
        """统计当前作用域内各部门及人数，按人数降序、部门名升序返回。"""
        norm = _normalize_allowed_ids(allowed_ids)
        if norm is not None and not norm:
            return []
        counts: dict[str, int] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for chunk in _chunked_allowed_ids(norm):
                    clauses, params = _build_scope_where(
                        include_inactive=include_inactive,
                        exclude_employee_id=exclude_employee_id,
                        allowed_chunk=chunk,
                    )
                    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                    await cur.execute(
                        f"SELECT department, COUNT(*) FROM wisp_employees {where_sql} GROUP BY department",
                        tuple(params),
                    )
                    for dept_raw, cnt in await cur.fetchall():
                        dept = str(dept_raw or "").strip()
                        counts[dept] = counts.get(dept, 0) + int(cnt)
        return sorted(counts.items(), key=lambda item: (-item[1], item[0]))

    async def _search_by_text_column(
        self,
        column: str,
        *,
        keyword: str,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        kw = keyword.strip()
        if not kw:
            raise ValueError("检索关键词不能为空")
        norm = _normalize_allowed_ids(allowed_ids)
        if norm is not None and not norm:
            return []
        if limit is not None:
            safe_limit: int | None = int(limit)
            if safe_limit < 1:
                raise ValueError("limit 必须为正整数")
        else:
            safe_limit = None
        match_expr = f"LOWER({column}) = LOWER(%s)" if exact else f"LOWER({column}) LIKE LOWER(%s) ESCAPE '\\\\'"
        match_value = kw if exact else f"%{_escape_like(kw)}%"
        collected: list[EmployeeRecord] = []
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for chunk in _chunked_allowed_ids(norm):
                    clauses, params = _build_scope_where(
                        include_inactive=include_inactive,
                        exclude_employee_id=exclude_employee_id,
                        allowed_chunk=chunk,
                    )
                    clauses.append(match_expr)
                    params.append(match_value)
                    sql = (
                        f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees "
                        f"WHERE {' AND '.join(clauses)} "
                        "ORDER BY display_name ASC, employee_id ASC"
                    )
                    if safe_limit is not None and chunk is None:
                        sql += " LIMIT %s"
                        params.append(safe_limit)
                    await cur.execute(sql, tuple(params))
                    collected.extend(_row_to_employee(row) for row in await cur.fetchall())
        if norm is not None:
            collected.sort(key=lambda r: (r.display_name, r.employee_id))
        return collected[:safe_limit] if safe_limit is not None else collected

    async def search_by_department(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        """按部门精确或模糊检索（支持作用域单调收窄；limit=None 返回允许集内全量匹配）。"""
        return await self._search_by_text_column(
            "department",
            keyword=keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def search_by_name(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        """按 display_name 精确或模糊检索（支持作用域单调收窄；limit=None 返回允许集内全量匹配）。"""
        return await self._search_by_text_column(
            "display_name",
            keyword=keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def search_by_title(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        """按 title 精确或模糊检索（支持作用域单调收窄；limit=None 返回允许集内全量匹配）。"""
        return await self._search_by_text_column(
            "title",
            keyword=keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def search_by_alias(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        """按 aliases_json 解析后执行大小写不敏感精确或子串匹配（limit=None 返回允许集内全量匹配）。"""
        kw = keyword.strip()
        if not kw:
            raise ValueError("检索关键词不能为空")
        norm = _normalize_allowed_ids(allowed_ids)
        if norm is not None and not norm:
            return []
        if limit is not None:
            safe_limit: int | None = int(limit)
            if safe_limit < 1:
                raise ValueError("limit 必须为正整数")
        else:
            safe_limit = None
        kw_cf = kw.casefold()
        candidates = await self.list_employees(
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=norm,
        )
        matched: list[EmployeeRecord] = []
        for rec in candidates:
            hit = (
                any(alias.strip().casefold() == kw_cf for alias in rec.aliases)
                if exact
                else any(kw_cf in alias.casefold() for alias in rec.aliases)
            )
            if hit:
                matched.append(rec)
                if safe_limit is not None and len(matched) >= safe_limit:
                    break
        return matched
