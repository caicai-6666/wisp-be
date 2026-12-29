"""wisp_guidance_notes 异步仓储：Guidance Box 5 状态机、优先级/去重、冷却认领、静默回写与巡检引擎。"""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timezone
from typing import Any, Literal, TypeVar

from asyncmy.errors import IntegrityError, OperationalError

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    GuidanceNoteRecord,
    GuidancePatrolSummary,
    GuidanceProgressEntry,
    GuidanceStatus,
    NotFoundError,
    PolicyViolationError,
    VALID_GUIDANCE_STATUSES,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
    to_mysql_utc_naive,
)

_MAX_PROGRESS_NOTES = 20
_DEADLOCK_MAX_ATTEMPTS = 6
_T = TypeVar("_T")


async def _run_with_deadlock_retry(
    operation: Callable[[], Awaitable[_T]],
    *,
    max_attempts: int = _DEADLOCK_MAX_ATTEMPTS,
) -> _T:
    """仅对 InnoDB 1213 死锁回滚执行有限次完整事务重试；超限原样抛出，绝不吞异常。"""
    for attempt in range(1, max_attempts + 1):
        try:
            return await operation()
        except OperationalError as exc:
            errno = exc.args[0] if exc.args else None
            if errno != 1213 or attempt >= max_attempts:
                raise
            await asyncio.sleep(0.005 * attempt + random.uniform(0.0, 0.005))
    raise RuntimeError("unreachable deadlock retry exit")

_GUIDANCE_COLUMNS = (
    "guidance_id, employee_id, topic, guidance_text, source_summary, "
    "source_event_id, idempotency_key, status, expires_at, consumed_at, "
    "producer_agent, priority, dedup_key, remind_interval_hours, max_reminders, "
    "remind_count, next_remind_at, last_reminded_at, last_wisp_updated_at, "
    "progress_notes_json, resolution_summary, version, created_at, updated_at"
)


def _parse_progress_notes(raw: Any) -> tuple[GuidanceProgressEntry, ...]:
    if raw is None:
        return ()
    data = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    if not isinstance(data, list):
        return ()
    entries: list[GuidanceProgressEntry] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        at = str(item.get("at") or "").strip()
        status = str(item.get("status") or "").strip()
        note = str(item.get("note") or "").strip()
        if at or status or note:
            entries.append(GuidanceProgressEntry(at=at, status=status, note=note))
    return tuple(entries)


def _dump_progress_notes(entries: Sequence[GuidanceProgressEntry]) -> str:
    trimmed = list(entries)[-_MAX_PROGRESS_NOTES:]
    return json.dumps(
        [{"at": e.at, "status": e.status, "note": e.note} for e in trimmed],
        ensure_ascii=False,
    )


def _row_to_guidance(row: Sequence[Any]) -> GuidanceNoteRecord:
    return GuidanceNoteRecord(
        guidance_id=row[0],
        employee_id=row[1],
        topic=row[2],
        guidance_text=row[3],
        source_summary=row[4],
        source_event_id=row[5],
        idempotency_key=row[6],
        status=row[7],
        expires_at=ensure_utc_datetime(row[8]),
        consumed_at=ensure_utc_datetime(row[9]),
        producer_agent=str(row[10] or "frozen_avatar"),
        priority=int(row[11] if row[11] is not None else 50),
        dedup_key=row[12],
        remind_interval_hours=int(row[13] if row[13] is not None else 12),
        max_reminders=int(row[14] if row[14] is not None else 3),
        remind_count=int(row[15] if row[15] is not None else 0),
        next_remind_at=ensure_utc_datetime(row[16]),
        last_reminded_at=ensure_utc_datetime(row[17]),
        last_wisp_updated_at=ensure_utc_datetime(row[18]),
        progress_notes=_parse_progress_notes(row[19]),
        resolution_summary=row[20],
        version=int(row[21]),
        created_at=ensure_utc_datetime(row[22]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[23]),  # type: ignore[arg-type]
    )


def _is_expired_by_ttl(expires_at_utc: datetime | None, db_now_utc: datetime) -> bool:
    return expires_at_utc is not None and expires_at_utc <= db_now_utc


def _is_exhausted_after_cooldown(
    *,
    remind_count: int,
    max_reminders: int,
    next_remind_at_utc: datetime | None,
    db_now_utc: datetime,
) -> bool:
    return remind_count >= max_reminders and (
        next_remind_at_utc is None or next_remind_at_utc <= db_now_utc
    )


class GuidanceNoteRepository:
    """Guidance Box 任务箱仓储（5 状态机、防间隙锁并发控制、冷却认领与自动巡检）。"""

    def __init__(
        self,
        db: MySQLResource,
        *,
        max_active: int = 5,
        default_remind_interval_hours: int = 12,
        default_max_reminders: int = 3,
    ) -> None:
        self.db = db
        self.max_active = max_active
        self.default_remind_interval_hours = max(1, min(int(default_remind_interval_hours), 720))
        self.default_max_reminders = max(1, min(int(default_max_reminders), 20))

    async def _sweep_open_rows_by_pk(
        self,
        cur: Any,
        *,
        owner_employee_id: str,
        db_now_utc: datetime,
    ) -> list[tuple[str, datetime | None, int, int, datetime | None, str | None, int, datetime]]:
        """在已持员工主键锁的事务内，逐行按 PK 升序加记录锁清扫过期/耗尽项（避免范围间隙锁）。"""
        await cur.execute(
            "SELECT guidance_id "
            "FROM wisp_guidance_notes "
            "WHERE employee_id = %s AND status IN ('pending', 'in_progress') "
            "ORDER BY guidance_id ASC",
            (owner_employee_id,),
        )
        raw_rows = list(await cur.fetchall())
        if not raw_rows:
            return []

        ids = sorted({str(r[0]) for r in raw_rows})
        expired_ids: list[str] = []
        remaining: list[tuple[str, datetime | None, int, int, datetime | None, str | None, int, datetime]] = []
        for gid in ids:
            await cur.execute(
                "SELECT guidance_id, status, expires_at, remind_count, max_reminders, next_remind_at, "
                "dedup_key, priority, created_at "
                "FROM wisp_guidance_notes WHERE guidance_id = %s FOR UPDATE",
                (gid,),
            )
            r = await cur.fetchone()
            if r is None:
                continue
            row_gid, st, exp_raw, rcnt_raw, rmax_raw, next_raw, dkey, prio_raw, created_raw = r
            if st not in ("pending", "in_progress"):
                continue
            exp_utc = ensure_utc_datetime(exp_raw)
            next_utc = ensure_utc_datetime(next_raw)
            rcnt = int(rcnt_raw if rcnt_raw is not None else 0)
            rmax = int(rmax_raw if rmax_raw is not None else self.default_max_reminders)
            if _is_expired_by_ttl(exp_utc, db_now_utc) or _is_exhausted_after_cooldown(
                remind_count=rcnt,
                max_reminders=rmax,
                next_remind_at_utc=next_utc,
                db_now_utc=db_now_utc,
            ):
                expired_ids.append(row_gid)
            else:
                remaining.append(
                    (
                        row_gid,
                        exp_utc,
                        rcnt,
                        rmax,
                        next_utc,
                        dkey,
                        int(prio_raw if prio_raw is not None else 50),
                        ensure_utc_datetime(created_raw),  # type: ignore[arg-type]
                    )
                )
        if expired_ids:
            now_naive = to_mysql_utc_naive(db_now_utc)
            for exp_gid in sorted(expired_ids):
                await cur.execute(
                    "UPDATE wisp_guidance_notes "
                    "SET status = 'expired', next_remind_at = NULL, version = version + 1, updated_at = %s "
                    "WHERE guidance_id = %s AND status IN ('pending', 'in_progress')",
                    (now_naive, exp_gid),
                )
        return remaining

    async def leave_note(
        self,
        *,
        owner_employee_id: str,
        topic: str,
        guidance_text: str,
        source_summary: str | None = None,
        source_event_id: str | None = None,
        idempotency_key: str | None = None,
        expires_at: datetime | None = None,
        guidance_id: str | None = None,
        producer_agent: str = "frozen_avatar",
        priority: int = 50,
        dedup_key: str | None = None,
        remind_interval_hours: int | None = None,
        max_reminders: int | None = None,
        next_remind_at: datetime | None = None,
    ) -> GuidanceNoteRecord:
        """按可信归属单事务锁员工主键行串行校验幂等键、开放去重键与上限，避免空表间隙锁死锁。"""
        if not topic.strip() or not guidance_text.strip():
            raise ValueError("topic 与 guidance_text 均不能为空")
        gid = ensure_uuid_v4(guidance_id, field_name="guidance_id") if guidance_id else new_uuid_v4()
        evt_id = (
            ensure_uuid_v4(source_event_id, field_name="source_event_id")
            if source_event_id is not None
            else None
        )
        idem_key: str | None = None
        if idempotency_key is not None:
            cleaned_key = idempotency_key.strip()
            if not cleaned_key or len(cleaned_key) > 128:
                raise ValueError("idempotency_key 必须为 1..128 字符非空字符串")
            idem_key = cleaned_key
        cleaned_dedup: str | None = None
        if dedup_key is not None:
            dval = dedup_key.strip()
            if not dval or len(dval) > 128:
                raise ValueError("dedup_key 必须为 1..128 字符非空字符串")
            cleaned_dedup = dval
        cleaned_producer = (producer_agent or "frozen_avatar").strip()[:64]
        if not cleaned_producer:
            cleaned_producer = "frozen_avatar"
        safe_priority = int(priority)
        if safe_priority < 0 or safe_priority > 100:
            raise ValueError("priority 必须在 0..100 之间")
        eff_interval = (
            int(remind_interval_hours)
            if remind_interval_hours is not None
            else self.default_remind_interval_hours
        )
        if eff_interval < 1 or eff_interval > 720:
            raise ValueError("remind_interval_hours 必须在 1..720 之间")
        eff_max_reminders = (
            int(max_reminders) if max_reminders is not None else self.default_max_reminders
        )
        if eff_max_reminders < 1 or eff_max_reminders > 20:
            raise ValueError("max_reminders 必须在 1..20 之间")
        expires_naive = to_mysql_utc_naive(expires_at) if expires_at is not None else None
        next_remind_naive = to_mysql_utc_naive(next_remind_at) if next_remind_at is not None else None

        async def _attempt_leave() -> GuidanceNoteRecord:
            async with self.db.transaction() as cur:
                # 先锁目标员工主键行：串行化同员工并发留条、认领、回写与巡检，保持全局统一锁序。
                await cur.execute(
                    "SELECT employee_id, UTC_TIMESTAMP(6) FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                    (owner_employee_id,),
                )
                emp_row = await cur.fetchone()
                if emp_row is None:
                    raise NotFoundError("employee_not_found", "目标员工不存在。")
                db_now_utc = ensure_utc_datetime(emp_row[1])
                assert db_now_utc is not None

                # 1. 全局 idempotency_key 幂等复用（优先于上限校验）。
                if idem_key is not None:
                    await cur.execute(
                        f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                        "WHERE employee_id = %s AND idempotency_key = %s LIMIT 1",
                        (owner_employee_id, idem_key),
                    )
                    existing = await cur.fetchone()
                    if existing is not None:
                        return _row_to_guidance(existing)

                # 2. 逐行按 PK 升序顺带清扫本员工已过期/提醒耗尽的开放记录。
                open_rows = await self._sweep_open_rows_by_pk(
                    cur,
                    owner_employee_id=owner_employee_id,
                    db_now_utc=db_now_utc,
                )

                # 3. 开放态未过期 dedup_key 去重（复用既有开放记录，不重复占名额）。
                if cleaned_dedup is not None:
                    dup_gid = next((r[0] for r in open_rows if r[5] == cleaned_dedup), None)
                    if dup_gid is not None:
                        await cur.execute(
                            f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes WHERE guidance_id = %s",
                            (dup_gid,),
                        )
                        dup_row = await cur.fetchone()
                        if dup_row is not None:
                            return _row_to_guidance(dup_row)

                # 4. 校验开放未过期任务上限。
                if len(open_rows) >= self.max_active:
                    raise PolicyViolationError(
                        "guidance_limit_reached",
                        f"有效小纸条数量已达上限 {self.max_active}。",
                    )

                eff_next_remind = (
                    next_remind_naive if next_remind_naive is not None else to_mysql_utc_naive(db_now_utc)
                )
                await cur.execute(
                    f"INSERT INTO wisp_guidance_notes ({_GUIDANCE_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, 'pending', %s, NULL, "
                    "%s, %s, %s, %s, %s, 0, %s, NULL, NULL, '[]', NULL, 1, "
                    "UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (
                        gid,
                        owner_employee_id,
                        topic,
                        guidance_text,
                        source_summary,
                        evt_id,
                        idem_key,
                        expires_naive,
                        cleaned_producer,
                        safe_priority,
                        cleaned_dedup,
                        eff_interval,
                        eff_max_reminders,
                        eff_next_remind,
                    ),
                )
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes WHERE guidance_id = %s",
                    (gid,),
                )
                row = await cur.fetchone()
            assert row is not None
            return _row_to_guidance(row)

        try:
            return await _run_with_deadlock_retry(_attempt_leave)
        except IntegrityError as exc:
            errno = exc.args[0] if exc.args else None
            err_msg = str(exc.args[1]) if len(exc.args) > 1 else str(exc)
            if idem_key is not None and errno == 1062 and "uk_wisp_guidance_idem" in err_msg:
                existing = await self.get_by_idempotency_key(
                    owner_employee_id=owner_employee_id,
                    idempotency_key=idem_key,
                )
                if existing is not None:
                    return existing
            raise

    async def claim_due_for_injection(
        self,
        *,
        owner_employee_id: str,
        limit: int = 2,
    ) -> list[GuidanceNoteRecord]:
        """单事务认领到期开放任务（清扫过期/耗尽项，按 priority DESC, created_at ASC 限流并推进冷却）。"""
        safe_limit = max(1, min(int(limit), 5))

        async def _attempt_claim() -> list[GuidanceNoteRecord]:
            async with self.db.transaction() as cur:
                await cur.execute(
                    "SELECT employee_id, UTC_TIMESTAMP(6) FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                    (owner_employee_id,),
                )
                emp_row = await cur.fetchone()
                if emp_row is None:
                    return []
                db_now_utc = ensure_utc_datetime(emp_row[1])
                assert db_now_utc is not None

                open_rows = await self._sweep_open_rows_by_pk(
                    cur,
                    owner_employee_id=owner_employee_id,
                    db_now_utc=db_now_utc,
                )
                eligible = [
                    r
                    for r in open_rows
                    if r[2] < r[3] and (r[4] is None or r[4] <= db_now_utc)
                ]
                if not eligible:
                    return []

                eligible.sort(key=lambda r: (-r[6], r[7], r[0]))
                selected_ids = [r[0] for r in eligible[:safe_limit]]
                now_naive = to_mysql_utc_naive(db_now_utc)
                for gid in sorted(selected_ids):
                    await cur.execute(
                        "UPDATE wisp_guidance_notes "
                        "SET remind_count = remind_count + 1, "
                        "last_reminded_at = %s, "
                        "next_remind_at = DATE_ADD(%s, INTERVAL remind_interval_hours HOUR), "
                        "version = version + 1, "
                        "updated_at = %s "
                        "WHERE guidance_id = %s",
                        (now_naive, now_naive, now_naive, gid),
                    )

                ph = ",".join(["%s"] * len(selected_ids))
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes WHERE guidance_id IN ({ph})",
                    tuple(selected_ids),
                )
                fetched = [_row_to_guidance(r) for r in await cur.fetchall()]
            order_map = {gid: idx for idx, gid in enumerate(selected_ids)}
            fetched.sort(key=lambda rec: order_map.get(rec.guidance_id, 999))
            return fetched

        return await _run_with_deadlock_retry(_attempt_claim)

    async def update_from_wisp(
        self,
        *,
        owner_employee_id: str,
        guidance_id: str,
        expected_version: int,
        status: Literal["in_progress", "done", "failed"],
        note: str,
    ) -> GuidanceNoteRecord:
        """前台 Wisp 静默回写进展或终态（乐观锁、追加最多 20 条轨迹、推进冷却或落终态）。"""
        if status not in ("in_progress", "done", "failed"):
            raise ValueError(f"非法 Wisp 回写状态：{status}")
        cleaned_note = note.strip()
        if not cleaned_note:
            raise ValueError("回写说明 note 不能为空")
        cleaned_note = cleaned_note[:500]
        gid = ensure_uuid_v4(guidance_id, field_name="guidance_id")

        async def _attempt_update() -> GuidanceNoteRecord:
            async with self.db.transaction() as cur:
                # 统一锁序：先锁员工主键行，再按单主键锁任务行，杜绝与 leave/claim/patrol 交叉死锁。
                await cur.execute(
                    "SELECT employee_id FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                    (owner_employee_id,),
                )
                if await cur.fetchone() is None:
                    raise NotFoundError("guidance_not_found", "小纸条不存在或无权限操作。")
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS}, UTC_TIMESTAMP(6) "
                    "FROM wisp_guidance_notes "
                    "WHERE guidance_id = %s AND employee_id = %s FOR UPDATE",
                    (gid, owner_employee_id),
                )
                current = await cur.fetchone()
                if current is None:
                    raise NotFoundError("guidance_not_found", "小纸条不存在或无权限操作。")
                record = _row_to_guidance(current[:24])
                db_now_utc = ensure_utc_datetime(current[24])
                assert db_now_utc is not None

                if record.status not in ("pending", "in_progress"):
                    raise PolicyViolationError("invalid_guidance_transition", "仅待执行或跟进中任务允许回写。")
                if record.version != expected_version:
                    raise ConflictError("guidance_version_conflict", "任务版本已变更，请稍后再试。")
                if status in ("in_progress", "done") and _is_expired_by_ttl(record.expires_at, db_now_utc):
                    raise PolicyViolationError("guidance_expired", "小纸条已过期，无法更新或核销。")

                now_iso = db_now_utc.astimezone(timezone.utc).isoformat()
                entries = [*record.progress_notes, GuidanceProgressEntry(at=now_iso, status=status, note=cleaned_note)]
                progress_json = _dump_progress_notes(entries)
                now_naive = to_mysql_utc_naive(db_now_utc)

                if status == "in_progress":
                    await cur.execute(
                        "UPDATE wisp_guidance_notes "
                        "SET status = 'in_progress', "
                        "next_remind_at = DATE_ADD(%s, INTERVAL remind_interval_hours HOUR), "
                        "last_wisp_updated_at = %s, "
                        "progress_notes_json = %s, "
                        "resolution_summary = %s, "
                        "version = version + 1, "
                        "updated_at = %s "
                        "WHERE guidance_id = %s AND employee_id = %s "
                        "AND status IN ('pending', 'in_progress') AND version = %s",
                        (now_naive, now_naive, progress_json, cleaned_note, now_naive, gid, owner_employee_id, expected_version),
                    )
                else:
                    await cur.execute(
                        "UPDATE wisp_guidance_notes "
                        "SET status = %s, "
                        "consumed_at = %s, "
                        "next_remind_at = NULL, "
                        "last_wisp_updated_at = %s, "
                        "progress_notes_json = %s, "
                        "resolution_summary = %s, "
                        "version = version + 1, "
                        "updated_at = %s "
                        "WHERE guidance_id = %s AND employee_id = %s "
                        "AND status IN ('pending', 'in_progress') AND version = %s",
                        (
                            status,
                            now_naive,
                            now_naive,
                            progress_json,
                            cleaned_note,
                            now_naive,
                            gid,
                            owner_employee_id,
                            expected_version,
                        ),
                    )
                if cur.rowcount != 1:
                    raise ConflictError("guidance_version_conflict", "任务版本已变更，请稍后再试。")
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes WHERE guidance_id = %s",
                    (gid,),
                )
                updated = await cur.fetchone()
            assert updated is not None
            return _row_to_guidance(updated)

        return await _run_with_deadlock_retry(_attempt_update)

    async def run_patrol_once(self, *, now: datetime | None = None) -> GuidancePatrolSummary:
        """全局巡检收口已过 TTL 或提醒耗尽且末次冷却已过的开放任务（按员工短事务统一锁序，不向对话树发消息）。"""
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                if now is None:
                    await cur.execute("SELECT UTC_TIMESTAMP(6)")
                    now_utc = ensure_utc_datetime((await cur.fetchone())[0])
                    assert now_utc is not None
                else:
                    now_utc = ensure_utc_datetime(now)
                    assert now_utc is not None
                now_naive = to_mysql_utc_naive(now_utc)

                await cur.execute(
                    "SELECT guidance_id, employee_id "
                    "FROM wisp_guidance_notes "
                    "WHERE status IN ('pending', 'in_progress') "
                    "  AND ("
                    "    (expires_at IS NOT NULL AND expires_at <= %s) "
                    "    OR (remind_count >= max_reminders AND (next_remind_at IS NULL OR next_remind_at <= %s))"
                    "  ) "
                    "ORDER BY employee_id ASC, guidance_id ASC",
                    (now_naive, now_naive),
                )
                cand_rows = list(await cur.fetchall())

        by_employee: dict[str, list[str]] = {}
        for gid, emp_id in cand_rows:
            by_employee.setdefault(str(emp_id), []).append(str(gid))

        total_ttl = 0
        total_exhaust = 0
        for emp_id in sorted(by_employee):
            emp_gids = sorted(set(by_employee[emp_id]))

            async def _expire_for_employee(
                _emp_id: str = emp_id,
                _gids: list[str] = emp_gids,
            ) -> tuple[int, int]:
                ttl_ids: list[str] = []
                exhaust_ids: list[str] = []
                async with self.db.transaction() as cur:
                    # 统一锁序：员工主表行存在时先锁员工主键行；孤儿任务（主表行缺失）不跳过，继续按 PK 升序加记录锁复核收口。
                    await cur.execute(
                        "SELECT employee_id FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                        (_emp_id,),
                    )
                    await cur.fetchone()
                    for gid in _gids:
                        await cur.execute(
                            "SELECT status, expires_at, remind_count, max_reminders, next_remind_at "
                            "FROM wisp_guidance_notes WHERE guidance_id = %s AND employee_id = %s FOR UPDATE",
                            (gid, _emp_id),
                        )
                        row = await cur.fetchone()
                        if row is None:
                            continue
                        st, exp_raw, rcnt_raw, rmax_raw, next_raw = row
                        if st not in ("pending", "in_progress"):
                            continue
                        exp_utc = ensure_utc_datetime(exp_raw)
                        next_utc = ensure_utc_datetime(next_raw)
                        rcnt = int(rcnt_raw if rcnt_raw is not None else 0)
                        rmax = int(rmax_raw if rmax_raw is not None else self.default_max_reminders)
                        if _is_expired_by_ttl(exp_utc, now_utc):
                            ttl_ids.append(gid)
                        elif _is_exhausted_after_cooldown(
                            remind_count=rcnt,
                            max_reminders=rmax,
                            next_remind_at_utc=next_utc,
                            db_now_utc=now_utc,
                        ):
                            exhaust_ids.append(gid)
                    for exp_gid in sorted(ttl_ids + exhaust_ids):
                        await cur.execute(
                            "UPDATE wisp_guidance_notes "
                            "SET status = 'expired', next_remind_at = NULL, version = version + 1, updated_at = %s "
                            "WHERE guidance_id = %s AND status IN ('pending', 'in_progress')",
                            (now_naive, exp_gid),
                        )
                return len(ttl_ids), len(exhaust_ids)

            emp_ttl, emp_exhaust = await _run_with_deadlock_retry(_expire_for_employee)
            total_ttl += emp_ttl
            total_exhaust += emp_exhaust

        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT "
                    "  COUNT(*) AS open_cnt, "
                    "  COALESCE(SUM(CASE WHEN remind_count < max_reminders "
                    "    AND (next_remind_at IS NULL OR next_remind_at <= %s) THEN 1 ELSE 0 END), 0) AS due_cnt "
                    "FROM wisp_guidance_notes "
                    "WHERE status IN ('pending', 'in_progress') "
                    "  AND (expires_at IS NULL OR expires_at > %s) "
                    "  AND NOT (remind_count >= max_reminders "
                    "    AND (next_remind_at IS NULL OR next_remind_at <= %s))",
                    (now_naive, now_naive, now_naive),
                )
                stat_row = await cur.fetchone()
        open_count = int(stat_row[0]) if stat_row is not None else 0
        due_count = int(stat_row[1]) if stat_row is not None else 0

        return GuidancePatrolSummary(
            expired_by_ttl=total_ttl,
            expired_by_max_reminders=total_exhaust,
            total_expired=total_ttl + total_exhaust,
            due_count=due_count,
            open_count=open_count,
        )

    async def get_by_idempotency_key(
        self,
        *,
        owner_employee_id: str,
        idempotency_key: str,
    ) -> GuidanceNoteRecord | None:
        cleaned_key = idempotency_key.strip()
        if not cleaned_key:
            return None
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                    "WHERE employee_id = %s AND idempotency_key = %s LIMIT 1",
                    (owner_employee_id, cleaned_key),
                )
                row = await cur.fetchone()
        return _row_to_guidance(row) if row is not None else None

    async def count_active_for_owner(
        self,
        *,
        owner_employee_id: str,
    ) -> int:
        """精确统计本人当前开放（pending/in_progress）且未过期未耗尽的任务总数。"""
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT COUNT(*) FROM wisp_guidance_notes "
                    "WHERE employee_id = %s AND status IN ('pending', 'in_progress') "
                    "AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6)) "
                    "AND NOT (remind_count >= max_reminders AND (next_remind_at IS NULL OR next_remind_at <= UTC_TIMESTAMP(6)))",
                    (owner_employee_id,),
                )
                row = await cur.fetchone()
        return int(row[0]) if row is not None else 0

    async def list_active_for_owner(
        self,
        *,
        owner_employee_id: str,
        limit: int | None = None,
    ) -> list[GuidanceNoteRecord]:
        """仅返回本人开放且未过期的任务（按 priority DESC, created_at ASC, guidance_id ASC 排序）。"""
        safe_limit = max(1, min(int(limit if limit is not None else self.max_active), self.max_active))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                    "WHERE employee_id = %s AND status IN ('pending', 'in_progress') "
                    "AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6)) "
                    "AND NOT (remind_count >= max_reminders AND (next_remind_at IS NULL OR next_remind_at <= UTC_TIMESTAMP(6))) "
                    "ORDER BY priority DESC, created_at ASC, guidance_id ASC LIMIT %s",
                    (owner_employee_id, safe_limit),
                )
                rows = await cur.fetchall()
        return [_row_to_guidance(row) for row in rows]

    async def list_box_for_employee(
        self,
        *,
        owner_employee_id: str,
        statuses: Sequence[GuidanceStatus] | None = None,
        source_event_id: str | None = None,
        limit: int = 50,
    ) -> list[GuidanceNoteRecord]:
        """预留后台只读查 Box 接口：支持按状态集与来源事件过滤。"""
        safe_limit = max(1, min(int(limit), 200))
        clauses = ["employee_id = %s"]
        params: list[Any] = [owner_employee_id]
        if statuses is not None:
            norm_statuses = [s for s in statuses if s in VALID_GUIDANCE_STATUSES]
            if not norm_statuses:
                return []
            ph = ",".join(["%s"] * len(norm_statuses))
            clauses.append(f"status IN ({ph})")
            params.extend(norm_statuses)
        if source_event_id is not None and source_event_id.strip():
            clauses.append("source_event_id = %s")
            params.append(ensure_uuid_v4(source_event_id.strip(), field_name="source_event_id"))
        params.append(safe_limit)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                    f"WHERE {' AND '.join(clauses)} "
                    "ORDER BY priority DESC, created_at ASC, guidance_id ASC LIMIT %s",
                    tuple(params),
                )
                rows = await cur.fetchall()
        return [_row_to_guidance(row) for row in rows]

    async def list_by_source_event(
        self,
        *,
        source_event_id: str,
        limit: int = 100,
    ) -> list[GuidanceNoteRecord]:
        """预留后台只读查 Box 接口：按来源事件查询关联任务进展。"""
        evt_id = ensure_uuid_v4(source_event_id.strip(), field_name="source_event_id")
        safe_limit = max(1, min(int(limit), 200))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_GUIDANCE_COLUMNS} FROM wisp_guidance_notes "
                    "WHERE source_event_id = %s "
                    "ORDER BY priority DESC, created_at ASC, guidance_id ASC LIMIT %s",
                    (evt_id, safe_limit),
                )
                rows = await cur.fetchall()
        return [_row_to_guidance(row) for row in rows]

    async def mark_consumed(
        self,
        *,
        owner_employee_id: str,
        guidance_id: str,
        expected_version: int,
        note: str = "已完成处理",
    ) -> GuidanceNoteRecord:
        return await self.update_from_wisp(
            owner_employee_id=owner_employee_id,
            guidance_id=guidance_id,
            expected_version=expected_version,
            status="done",
            note=note,
        )

    async def mark_dismissed(
        self,
        *,
        owner_employee_id: str,
        guidance_id: str,
        expected_version: int,
        note: str = "已终止或忽略",
    ) -> GuidanceNoteRecord:
        return await self.update_from_wisp(
            owner_employee_id=owner_employee_id,
            guidance_id=guidance_id,
            expected_version=expected_version,
            status="failed",
            note=note,
        )
