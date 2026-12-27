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
                    f"INSERT INTO wisp_employees ({_EMPLOYEE_COLUMNS}) "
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
