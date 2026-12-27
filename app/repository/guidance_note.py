"""wisp_guidance_notes 异步仓储：小纸条上限控制、过期自动过滤与乐观锁消费。"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    GuidanceNoteRecord,
    NotFoundError,
    PolicyViolationError,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
)

_GUIDANCE_COLUMNS = (
    "guidance_id, employee_id, topic, guidance_text, source_summary, "
    "status, expires_at, consumed_at, version, created_at, updated_at"
)


def _row_to_guidance(row: Sequence[Any]) -> GuidanceNoteRecord:
    return GuidanceNoteRecord(
        guidance_id=row[0],
        employee_id=row[1],
        topic=row[2],
        guidance_text=row[3],
        source_summary=row[4],
        status=row[5],
        expires_at=ensure_utc_datetime(row[6]),
        consumed_at=ensure_utc_datetime(row[7]),
        version=int(row[8]),
        created_at=ensure_utc_datetime(row[9]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[10]),  # type: ignore[arg-type]
    )


class GuidanceNoteRepository:
    """分身小纸条与前台提示队列仓储。"""

    def __init__(self, db: MySQLResource, *, max_active: int = 5) -> None:
        self.db = db
        self.max_active = max_active

    async def leave_note(
        self,
        *,
        owner_employee_id: str,
        topic: str,
        guidance_text: str,
        source_summary: str | None = None,
        expires_at: datetime | None = None,
        guidance_id: str | None = None,
    ) -> GuidanceNoteRecord:
        """按可信归属单事务锁员工行串行校验上限，避免空表 COUNT FOR UPDATE 间隙锁死锁。"""
        if not topic.strip() or not guidance_text.strip():
            raise ValueError("topic 与 guidance_text 均不能为空")
        gid = ensure_uuid_v4(guidance_id, field_name="guidance_id") if guidance_id else new_uuid_v4()
        expires_naive = (
            ensure_utc_datetime(expires_at).replace(tzinfo=None)  # type: ignore[union-attr]
            if expires_at is not None
            else None
        )
        async with self.db.transaction() as cur:
            # 先锁目标员工主键行：串行化同员工并发留条，同时隔离不同员工互不阻塞。
            await cur.execute(
                "SELECT employee_id FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                (owner_employee_id,),
            )
            if await cur.fetchone() is None:
                raise NotFoundError("employee_not_found", "目标员工不存在。")
            # 事务内首次普通快照读在获得员工锁之后建立 Read View，可见前序已提交记录，
            # 既保证同员工 max_active 准确，又避免空范围 supremum 间隙锁引发跨员工 1213 死锁。
            await cur.execute(
                "SELECT COUNT(*) FROM wisp_guidance_notes "
                "WHERE employee_id = %s AND status = 'active' "
                "AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6))",
                (owner_employee_id,),
            )
            active_count = int((await cur.fetchone())[0])
            if active_count >= self.max_active:
                raise PolicyViolationError("guidance_limit_reached", f"有效小纸条数量已达上限 {self.max_active}。")
            await cur.execute(
                f"INSERT INTO wisp_guidance_notes ({_GUIDANCE_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, 'active', %s, NULL, 1, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                (gid, owner_employee_id, topic, guidance_text, source_summary, expires_naive),
            )
            await cur.execute(f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes WHERE guidance_id = %s", (gid,))
            row = await cur.fetchone()
        assert row is not None
        return _row_to_guidance(row)

    async def list_active_for_owner(
        self,
        *,
        owner_employee_id: str,
        limit: int | None = None,
    ) -> list[GuidanceNoteRecord]:
        """仅返回本人 active 且未过期的小纸条（按创建时间升序）。"""
        safe_limit = max(1, min(int(limit if limit is not None else self.max_active), self.max_active))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                    "WHERE employee_id = %s AND status = 'active' "
                    "AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6)) "
                    "ORDER BY created_at ASC, guidance_id ASC LIMIT %s",
                    (owner_employee_id, safe_limit),
                )
                rows = await cur.fetchall()
        return [_row_to_guidance(row) for row in rows]

    async def mark_consumed(
        self,
        *,
        owner_employee_id: str,
        guidance_id: str,
        expected_version: int,
    ) -> GuidanceNoteRecord:
        return await self._transition(
            owner_employee_id=owner_employee_id,
            guidance_id=guidance_id,
            expected_version=expected_version,
            target_status="consumed",
            set_consumed_at=True,
        )

    async def mark_dismissed(
        self,
        *,
        owner_employee_id: str,
        guidance_id: str,
        expected_version: int,
    ) -> GuidanceNoteRecord:
        return await self._transition(
            owner_employee_id=owner_employee_id,
            guidance_id=guidance_id,
            expected_version=expected_version,
            target_status="dismissed",
            set_consumed_at=False,
        )

    async def _transition(
        self,
        *,
        owner_employee_id: str,
        guidance_id: str,
        expected_version: int,
        target_status: str,
        set_consumed_at: bool,
    ) -> GuidanceNoteRecord:
        gid = ensure_uuid_v4(guidance_id, field_name="guidance_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                "WHERE guidance_id = %s AND employee_id = %s FOR UPDATE",
                (gid, owner_employee_id),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("guidance_not_found", "小纸条不存在或无权限操作。")
            if current[5] != "active":
                raise PolicyViolationError("invalid_guidance_transition", "仅 active 状态允许流转。")
            if int(current[8]) != expected_version:
                raise ConflictError("guidance_version_conflict", "小纸条版本已变更，请刷新后重试。")
            consumed_sql = "UTC_TIMESTAMP(6)" if set_consumed_at else "NULL"
            await cur.execute(
                f"UPDATE wisp_guidance_notes SET status = %s, consumed_at = {consumed_sql}, "
                "version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE guidance_id = %s AND employee_id = %s AND status = 'active' AND version = %s",
                (target_status, gid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("guidance_version_conflict", "小纸条版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes WHERE guidance_id = %s", (gid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_guidance(updated)
