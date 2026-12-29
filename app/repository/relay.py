"""wisp_relays 异步仓储：五态迁移、链根行锁语音抢占与方案 A 引用锁校验。"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from typing import Any, Literal

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    NotFoundError,
    OutboundRelayIntent,
    PolicyViolationError,
    RelayRecord,
    RelayStatus,
    ResolveRelayResult,
    VALID_OUTBOUND_INTENTS,
    VALID_RELAY_STATUSES,
    VoiceReminderClaimResult,
    WindowRelayItem,
    dump_json_list,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
    parse_json_list,
    to_mysql_utc_naive,
)
from .artifact import ArtifactRepository
from .work_note import WorkNoteRepository

_RELAY_COLUMNS = (
    "relay_id, correlation_id, parent_relay_id, from_employee_id, to_employee_id, "
    "intent, hop_count, no_reply_needed, status, summary, expected_items_json, "
    "reply_summary, cited_note_ids_json, cited_artifact_ids_json, owner_notified_at, voice_reminded_at, "
    "version, created_at, updated_at"
)


def _row_to_relay(row: Sequence[Any]) -> RelayRecord:
    return RelayRecord(
        relay_id=row[0],
        correlation_id=row[1],
        parent_relay_id=row[2],
        from_employee_id=row[3],
        to_employee_id=row[4],
        intent=row[5],
        hop_count=int(row[6]),
        no_reply_needed=bool(row[7]),
        status=row[8],
        summary=row[9],
        expected_items=parse_json_list(row[10]),
        reply_summary=row[11],
        cited_note_ids=parse_json_list(row[12]),
        cited_artifact_ids=parse_json_list(row[13]),
        owner_notified_at=ensure_utc_datetime(row[14]),
        voice_reminded_at=ensure_utc_datetime(row[15]),
        version=int(row[16]),
        created_at=ensure_utc_datetime(row[17]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[18]),  # type: ignore[arg-type]
    )


class RelayRepository:
    """跨 Wisp 异步协同流水仓储，收口回复/关闭门禁与并发抢占协议。"""

    def __init__(self, db: MySQLResource, *, max_hops: int = 3) -> None:
        self.db = db
        self.max_hops = max_hops

    async def create_outbound(
        self,
        *,
        owner_employee_id: str,
        to_employee_id: str,
        intent: OutboundRelayIntent,
        summary: str,
        expected_items: Sequence[str] = (),
        no_reply_needed: bool = False,
        correlation_id: str | None = None,
        parent_relay_id: str | None = None,
        relay_id: str | None = None,
        cited_artifact_ids: Sequence[str] = (),
    ) -> RelayRecord:
        """发起主动出站协同（严禁 reply/close 绕过 resolve_relay 门禁）。"""
        if intent not in VALID_OUTBOUND_INTENTS:
            raise PolicyViolationError("invalid_outbound_intent", "send_wisp_message 仅允许 ask、notify 或 handoff。")
        if intent == "notify" and not no_reply_needed:
            raise PolicyViolationError("invalid_notify_flag", "intent='notify' 必须配合 no_reply_needed=true。")
        if intent in {"ask", "handoff"} and no_reply_needed:
            raise PolicyViolationError("invalid_reply_flag", "intent='ask'/'handoff' 必须配合 no_reply_needed=false。")
        if owner_employee_id == to_employee_id:
            raise PolicyViolationError("self_relay_forbidden", "禁止向自己发起跨同事协同。")
        if not summary.strip():
            raise ValueError("协同摘要不能为空")

        rid = ensure_uuid_v4(relay_id, field_name="relay_id") if relay_id else new_uuid_v4()
        pid = ensure_uuid_v4(parent_relay_id, field_name="parent_relay_id") if parent_relay_id else None
        req_corr = ensure_uuid_v4(correlation_id, field_name="correlation_id") if correlation_id else None

        async with self.db.transaction() as cur:
            await cur.execute(
                "SELECT status FROM wisp_employees WHERE employee_id = %s",
                (to_employee_id,),
            )
            target_emp = await cur.fetchone()
            if target_emp is None or target_emp[0] != "active":
                raise PolicyViolationError("target_employee_inactive", "目标同事不存在或未在职。")

            if pid is not None:
                await cur.execute(
                    f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s FOR UPDATE",
                    (pid,),
                )
                parent = await cur.fetchone()
                # 先校验父记录存在且当前主人为合法参与方，再校验 correlation_id，避免向非参与方泄露存在性或错误差异。
                if parent is None:
                    raise NotFoundError("parent_relay_not_found", "父协同记录不存在或无权限续聊。")
                parent_rec = _row_to_relay(parent)
                if owner_employee_id not in (parent_rec.from_employee_id, parent_rec.to_employee_id):
                    raise NotFoundError("parent_relay_not_found", "父协同记录不存在或无权限续聊。")
                parent_corr = parent_rec.correlation_id
                if req_corr is not None and req_corr != parent_corr:
                    raise PolicyViolationError("correlation_mismatch", "续聊 correlation_id 与父记录不一致。")
                if owner_employee_id == parent_rec.to_employee_id and parent_rec.status in (
                    "waiting_reply",
                    "pending_owner_review",
                ):
                    raise PolicyViolationError("must_use_resolve_relay", "待回复协同接收方必须通过 resolve_relay 回复。")
                # 同 parent_relay_id + 归一化摘要指纹防重复投递（程序级守卫）。
                norm_summary = " ".join(summary.strip().split())
                summary_fp = hashlib.sha256(norm_summary.encode("utf-8")).hexdigest()
                await cur.execute(
                    "SELECT summary FROM wisp_relays "
                    "WHERE parent_relay_id = %s AND from_employee_id = %s AND to_employee_id = %s AND intent = %s",
                    (pid, owner_employee_id, to_employee_id, intent),
                )
                for (existing_summary,) in await cur.fetchall():
                    existing_fp = hashlib.sha256(" ".join(str(existing_summary).strip().split()).encode("utf-8")).hexdigest()
                    if existing_fp == summary_fp:
                        raise PolicyViolationError(
                            "duplicate_outbound_relay",
                            "相同父协同与摘要的出站请求已存在，已阻止重复投递。",
                        )
                final_corr = parent_corr
                hop_count = parent_rec.hop_count + 1
            else:
                if req_corr is not None:
                    raise PolicyViolationError("correlation_requires_parent", "携带 correlation_id 续聊时必须指定 parent_relay_id。")
                final_corr = new_uuid_v4()
                hop_count = 1

            if hop_count > self.max_hops:
                raise PolicyViolationError("max_hops_exceeded", f"协同转发跳数已超出上限 {self.max_hops}。")

            verified_artifact_ids = await ArtifactRepository.lock_shareable_artifacts_in_tx(
                cur,
                owner_employee_id=owner_employee_id,
                artifact_ids=cited_artifact_ids,
            )

            status: RelayStatus = "closed" if intent == "notify" else "waiting_reply"
            await cur.execute(
                f"INSERT INTO wisp_relays ({_RELAY_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, '[]', %s, NULL, NULL, 1, "
                "UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                (
                    rid,
                    final_corr,
                    pid,
                    owner_employee_id,
                    to_employee_id,
                    intent,
                    hop_count,
                    1 if no_reply_needed else 0,
                    status,
                    summary,
                    dump_json_list(list(expected_items)),
                    dump_json_list(verified_artifact_ids),
                ),
            )
            await cur.execute(f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s", (rid,))
            row = await cur.fetchone()
        assert row is not None
        return _row_to_relay(row)

    async def get_for_owner(self, *, owner_employee_id: str, relay_id: str) -> RelayRecord | None:
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_RELAY_COLUMNS} FROM wisp_relays "
                    "WHERE relay_id = %s AND (from_employee_id = %s OR to_employee_id = %s)",
                    (rid, owner_employee_id, owner_employee_id),
                )
                row = await cur.fetchone()
        return _row_to_relay(row) if row else None

    async def list_by_ids_for_owner(
        self,
        *,
        owner_employee_id: str,
        relay_ids: Sequence[str],
    ) -> dict[str, RelayRecord]:
        """按 UUID v4 集合批量查询归属本人的协同记录（含 closed 态）。"""
        unique_ids = sorted(dict.fromkeys(ensure_uuid_v4(rid, field_name="relay_id") for rid in relay_ids))
        if not unique_ids:
            return {}
        result: dict[str, RelayRecord] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for start in range(0, len(unique_ids), 500):
                    chunk = unique_ids[start : start + 500]
                    placeholders = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        f"SELECT {_RELAY_COLUMNS} FROM wisp_relays "
                        f"WHERE relay_id IN ({placeholders}) "
                        "AND (from_employee_id = %s OR to_employee_id = %s)",
                        (*chunk, owner_employee_id, owner_employee_id),
                    )
                    for row in await cur.fetchall():
                        rec = _row_to_relay(row)
                        result[rec.relay_id] = rec
        return result

    async def list_for_owner(
        self,
        *,
        owner_employee_id: str,
        status_filter: RelayStatus | None = None,
        direction: Literal["inbound", "outbound", "all"] = "all",
        limit: int = 50,
    ) -> list[RelayRecord]:
        """未传 status_filter 默认排除 closed；显式传入可查询 5 态（含 closed）。"""
        if status_filter is not None and status_filter not in VALID_RELAY_STATUSES:
            raise ValueError(f"非法协同状态：{status_filter}")
        safe_limit = max(1, min(int(limit), 200))
        if direction == "inbound":
            scope_sql = "to_employee_id = %s"
            params: list[Any] = [owner_employee_id]
        elif direction == "outbound":
            scope_sql = "from_employee_id = %s"
            params = [owner_employee_id]
        elif direction == "all":
            scope_sql = "(from_employee_id = %s OR to_employee_id = %s)"
            params = [owner_employee_id, owner_employee_id]
        else:
            raise ValueError(f"非法查询方向：{direction}")

        sql = [f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE {scope_sql}"]
        if status_filter is None:
            sql.append("AND status <> 'closed'")
        else:
            sql.append("AND status = %s")
            params.append(status_filter)
        sql.append("ORDER BY updated_at DESC, relay_id DESC LIMIT %s")
        params.append(safe_limit)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_relay(row) for row in rows]

    async def count_for_owner(
        self,
        *,
        owner_employee_id: str,
        status_filter: RelayStatus | None = None,
        direction: Literal["inbound", "outbound", "all"] = "all",
    ) -> int:
        """精确统计符合条件的协同总条数（不受列表展示 limit 截断）。"""
        if status_filter is not None and status_filter not in VALID_RELAY_STATUSES:
            raise ValueError(f"非法协同状态：{status_filter}")
        if direction == "inbound":
            scope_sql = "to_employee_id = %s"
            params: list[Any] = [owner_employee_id]
        elif direction == "outbound":
            scope_sql = "from_employee_id = %s"
            params = [owner_employee_id]
        elif direction == "all":
            scope_sql = "(from_employee_id = %s OR to_employee_id = %s)"
            params = [owner_employee_id, owner_employee_id]
        else:
            raise ValueError(f"非法查询方向：{direction}")

        sql = [f"SELECT COUNT(*) FROM wisp_relays WHERE {scope_sql}"]
        if status_filter is None:
            sql.append("AND status <> 'closed'")
        else:
            sql.append("AND status = %s")
            params.append(status_filter)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                row = await cur.fetchone()
        return int(row[0]) if row is not None else 0

    async def resolve_direct_reply(
        self,
        *,
        owner_employee_id: str,
        relay_id: str,
        expected_version: int,
        reply_summary: str,
        cited_note_ids: Sequence[str] = (),
        cited_artifact_ids: Sequence[str] = (),
    ) -> RelayRecord:
        """方案 A 直答门禁：同事务按 wisp_relays -> wisp_work_notes -> wisp_artifacts 锁序校验至少一项公开证据。"""
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        if not reply_summary.strip():
            raise ValueError("reply_summary 不能为空")
        if not cited_note_ids and not cited_artifact_ids:
            raise PolicyViolationError(
                "cited_evidence_required",
                "方案 A 直接回复必须至少引用 1 条本人已共享笔记或公开原件。",
            )
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s FOR UPDATE",
                (rid,),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            current_rec = _row_to_relay(current)
            if current_rec.to_employee_id != owner_employee_id:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            if current_rec.status != "waiting_reply":
                raise PolicyViolationError("invalid_relay_transition", "当前状态不允许直接回复。")
            if current_rec.version != expected_version:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")

            verified_note_ids = (
                await WorkNoteRepository.lock_shareable_notes_in_tx(
                    cur,
                    owner_employee_id=owner_employee_id,
                    note_ids=cited_note_ids,
                )
                if cited_note_ids
                else []
            )
            verified_artifact_ids = await ArtifactRepository.lock_shareable_artifacts_in_tx(
                cur,
                owner_employee_id=owner_employee_id,
                artifact_ids=cited_artifact_ids,
            )

            await cur.execute(
                "UPDATE wisp_relays SET status = 'answered_direct', reply_summary = %s, "
                "cited_note_ids_json = %s, cited_artifact_ids_json = %s, owner_notified_at = UTC_TIMESTAMP(6), "
                "version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE relay_id = %s AND to_employee_id = %s AND status = 'waiting_reply' AND version = %s",
                (
                    reply_summary,
                    dump_json_list(verified_note_ids),
                    dump_json_list(verified_artifact_ids),
                    rid,
                    owner_employee_id,
                    expected_version,
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s", (rid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_relay(updated)

    async def request_owner_review(
        self,
        *,
        owner_employee_id: str,
        relay_id: str,
        expected_version: int,
    ) -> RelayRecord:
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s FOR UPDATE",
                (rid,),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            current_rec = _row_to_relay(current)
            if current_rec.to_employee_id != owner_employee_id:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            if current_rec.status != "waiting_reply":
                raise PolicyViolationError("invalid_relay_transition", "当前状态不允许转交主人确认。")
            if current_rec.version != expected_version:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            await cur.execute(
                "UPDATE wisp_relays SET status = 'pending_owner_review', version = version + 1, "
                "updated_at = UTC_TIMESTAMP(6) "
                "WHERE relay_id = %s AND to_employee_id = %s AND status = 'waiting_reply' AND version = %s",
                (rid, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s", (rid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_relay(updated)

    async def resolve_after_owner_confirm(
        self,
        *,
        owner_employee_id: str,
        relay_id: str,
        expected_version: int,
        reply_summary: str,
        cited_note_ids: Sequence[str] = (),
        cited_artifact_ids: Sequence[str] = (),
    ) -> RelayRecord:
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        if not reply_summary.strip():
            raise ValueError("reply_summary 不能为空")
        sanitized_ids = sorted({ensure_uuid_v4(nid, field_name="cited_note_id") for nid in cited_note_ids})
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s FOR UPDATE",
                (rid,),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            current_rec = _row_to_relay(current)
            if current_rec.to_employee_id != owner_employee_id:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            if current_rec.status != "pending_owner_review":
                raise PolicyViolationError("invalid_relay_transition", "仅待主人确认状态允许执行确认后回复。")
            if current_rec.version != expected_version:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            # 确认后回复的可选引用仅校验存在且归属本人，不擅自叠加直答的 shareable 可见性限制。
            if sanitized_ids:
                placeholders = ",".join(["%s"] * len(sanitized_ids))
                await cur.execute(
                    f"SELECT note_id FROM wisp_work_notes "
                    f"WHERE employee_id = %s AND note_id IN ({placeholders}) "
                    "ORDER BY note_id ASC FOR SHARE",
                    (owner_employee_id, *sanitized_ids),
                )
                matched = await cur.fetchall()
                if len(matched) != len(sanitized_ids):
                    raise PolicyViolationError("cited_note_invalid", "存在无效或非本人归属的引用笔记，已拒绝确认回复。")
            verified_artifact_ids = await ArtifactRepository.lock_shareable_artifacts_in_tx(
                cur,
                owner_employee_id=owner_employee_id,
                artifact_ids=cited_artifact_ids,
            )
            await cur.execute(
                "UPDATE wisp_relays SET status = 'answered_confirmed', reply_summary = %s, "
                "cited_note_ids_json = %s, cited_artifact_ids_json = %s, version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE relay_id = %s AND to_employee_id = %s AND status = 'pending_owner_review' AND version = %s",
                (
                    reply_summary,
                    dump_json_list(sanitized_ids),
                    dump_json_list(verified_artifact_ids),
                    rid,
                    owner_employee_id,
                    expected_version,
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s", (rid,))
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_relay(updated)

    async def close(
        self,
        *,
        owner_employee_id: str,
        relay_id: str,
        expected_version: int,
    ) -> ResolveRelayResult:
        """收发参与方关闭协同；已处于 closed 时幂等返回 no_change=True。"""
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s FOR UPDATE",
                (rid,),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            current_rec = _row_to_relay(current)
            if owner_employee_id not in (current_rec.from_employee_id, current_rec.to_employee_id):
                raise NotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
            if current_rec.status == "closed":
                return ResolveRelayResult(relay=current_rec, no_change=True)
            if current_rec.version != expected_version:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            await cur.execute(
                "UPDATE wisp_relays SET status = 'closed', version = version + 1, updated_at = UTC_TIMESTAMP(6) "
                "WHERE relay_id = %s AND version = %s",
                (rid, expected_version),
            )
            if cur.rowcount != 1:
                raise ConflictError("relay_version_conflict", "协同记录版本已变更，请刷新后重试。")
            await cur.execute(f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s", (rid,))
            updated = await cur.fetchone()
        assert updated is not None
        return ResolveRelayResult(relay=_row_to_relay(updated), no_change=False)

    async def claim_voice_reminder(
        self,
        *,
        owner_employee_id: str,
        correlation_id: str,
        relay_id: str,
        expected_version: int,
        voice_proactive_enabled: bool = True,
        pre_update_check: Callable[[], bool] | None = None,
    ) -> VoiceReminderClaimResult:
        """可串行化单次语音抢占协议：锁链根行 → 当前读整链复核 → 单行更新并递增版本。"""
        corr_id = ensure_uuid_v4(correlation_id, field_name="correlation_id")
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        if not voice_proactive_enabled:
            return VoiceReminderClaimResult(claimed=False, reason="proactive_disabled")

        async with self.db.transaction() as cur:
            # 1. 锁定同 correlation_id 链中唯一稳定根记录，串行化整链并发抢占（包含后续新增跳行）。
            await cur.execute(
                "SELECT relay_id FROM wisp_relays "
                "WHERE correlation_id = %s AND parent_relay_id IS NULL "
                "ORDER BY created_at ASC, relay_id ASC LIMIT 1 FOR UPDATE",
                (corr_id,),
            )
            root_row = await cur.fetchone()
            if root_row is None:
                return VoiceReminderClaimResult(claimed=False, reason="chain_root_missing")

            # 2. 同事务当前读复核整链是否已有任何提醒标记。
            await cur.execute(
                "SELECT COUNT(*) FROM wisp_relays "
                "WHERE correlation_id = %s AND voice_reminded_at IS NOT NULL FOR UPDATE",
                (corr_id,),
            )
            reminded_count = int((await cur.fetchone())[0])
            if reminded_count > 0:
                return VoiceReminderClaimResult(claimed=False, reason="already_reminded")

            # 3. 锁定目标行，核验可信归属、待确认状态、未提醒标记与预期版本。
            await cur.execute(
                f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s FOR UPDATE",
                (rid,),
            )
            target = await cur.fetchone()
            if target is None:
                return VoiceReminderClaimResult(claimed=False, reason="target_not_eligible")
            target_rec = _row_to_relay(target)
            if target_rec.correlation_id != corr_id or target_rec.to_employee_id != owner_employee_id:
                return VoiceReminderClaimResult(claimed=False, reason="target_not_eligible")
            if target_rec.status != "pending_owner_review" or target_rec.voice_reminded_at is not None:
                return VoiceReminderClaimResult(claimed=False, reason="target_state_changed")
            if target_rec.version != expected_version:
                return VoiceReminderClaimResult(claimed=False, reason="version_conflict")

            # 4. 复核员工仍处于在职且未开启 voice_dnd。
            await cur.execute(
                "SELECT status, voice_dnd FROM wisp_employees WHERE employee_id = %s FOR SHARE",
                (owner_employee_id,),
            )
            emp = await cur.fetchone()
            if emp is None or emp[0] != "active" or bool(emp[1]):
                return VoiceReminderClaimResult(claimed=False, reason="employee_dnd_or_inactive")

            # 4.5 在执行 UPDATE 前同步复核实时语音门禁（在线、非说话、非播报、冷却期满、开关开启），零 await 窗口。
            if pre_update_check is not None and not pre_update_check():
                return VoiceReminderClaimResult(claimed=False, reason="live_gate_blocked")

            # 5. 仅更新目标单行并递增版本，受影响行数=1 提交后才成为唯一赢家。
            await cur.execute(
                "UPDATE wisp_relays SET voice_reminded_at = UTC_TIMESTAMP(6), version = version + 1, "
                "updated_at = UTC_TIMESTAMP(6) "
                "WHERE relay_id = %s AND correlation_id = %s AND to_employee_id = %s "
                "AND status = 'pending_owner_review' AND voice_reminded_at IS NULL AND version = %s",
                (rid, corr_id, owner_employee_id, expected_version),
            )
            if cur.rowcount != 1:
                return VoiceReminderClaimResult(claimed=False, reason="claim_lost")
            await cur.execute(f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s", (rid,))
            updated = await cur.fetchone()
        assert updated is not None
        return VoiceReminderClaimResult(claimed=True, reason="claimed", relay=_row_to_relay(updated))

    async def list_unclaimed_for_miner(
        self,
        cutoff_at: datetime,
        *,
        fresh_grace_minutes: int = 0,
        limit: int = 200,
    ) -> list[RelayRecord]:
        """后台全域只读：按 cutoff_at 冻结快照，返回尚未被 wisp_event_items 认领的交互记录。"""
        if fresh_grace_minutes < 0:
            raise ValueError("fresh_grace_minutes 不能为负数")
        if not 1 <= int(limit) <= 1000:
            raise ValueError("limit 必须在 1..1000 之间")
        effective_cutoff = to_mysql_utc_naive(cutoff_at) - timedelta(minutes=int(fresh_grace_minutes))
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_RELAY_COLUMNS} FROM wisp_relays r "
                    "WHERE r.created_at <= %s "
                    "AND NOT EXISTS (SELECT 1 FROM wisp_event_items ei WHERE ei.relay_id = r.relay_id) "
                    "ORDER BY r.created_at ASC, r.relay_id ASC LIMIT %s",
                    (effective_cutoff, int(limit)),
                )
                rows = await cur.fetchall()
        return [_row_to_relay(row) for row in rows]

    async def list_all_unclaimed_for_miner(
        self,
        cutoff_at: datetime,
        *,
        fresh_grace_minutes: int = 0,
        page_size: int = 500,
    ) -> list[RelayRecord]:
        """后台全域只读：按 (created_at, relay_id) 键集分页全量冻结 <= cutoff_at 的未认领记录。"""
        if fresh_grace_minutes < 0:
            raise ValueError("fresh_grace_minutes 不能为负数")
        safe_page = max(1, min(int(page_size), 1000))
        effective_cutoff = to_mysql_utc_naive(cutoff_at) - timedelta(minutes=int(fresh_grace_minutes))
        collected: list[RelayRecord] = []
        cursor_ts: datetime | None = None
        cursor_id: str | None = None
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                while True:
                    if cursor_ts is None or cursor_id is None:
                        await cur.execute(
                            f"SELECT {_RELAY_COLUMNS} FROM wisp_relays r "
                            "WHERE r.created_at <= %s "
                            "AND NOT EXISTS (SELECT 1 FROM wisp_event_items ei WHERE ei.relay_id = r.relay_id) "
                            "ORDER BY r.created_at ASC, r.relay_id ASC LIMIT %s",
                            (effective_cutoff, safe_page),
                        )
                    else:
                        await cur.execute(
                            f"SELECT {_RELAY_COLUMNS} FROM wisp_relays r "
                            "WHERE r.created_at <= %s "
                            "AND (r.created_at > %s OR (r.created_at = %s AND r.relay_id > %s)) "
                            "AND NOT EXISTS (SELECT 1 FROM wisp_event_items ei WHERE ei.relay_id = r.relay_id) "
                            "ORDER BY r.created_at ASC, r.relay_id ASC LIMIT %s",
                            (effective_cutoff, cursor_ts, cursor_ts, cursor_id, safe_page),
                        )
                    rows = await cur.fetchall()
                    if not rows:
                        break
                    batch = [_row_to_relay(row) for row in rows]
                    collected.extend(batch)
                    cursor_ts = to_mysql_utc_naive(batch[-1].created_at)
                    cursor_id = batch[-1].relay_id
                    if len(batch) < safe_page:
                        break
        return collected

    async def list_by_correlation_for_miner(
        self,
        correlation_id: str,
        *,
        cutoff_at: datetime | None = None,
    ) -> list[RelayRecord]:
        """后台全域只读：无单员工过滤拉取整条硬链，传入 cutoff_at 时同步截断冻结边界。"""
        corr_id = ensure_uuid_v4(correlation_id, field_name="correlation_id")
        sql = [f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE correlation_id = %s"]
        params: list[Any] = [corr_id]
        if cutoff_at is not None:
            sql.append("AND created_at <= %s")
            params.append(to_mysql_utc_naive(cutoff_at))
        sql.append("ORDER BY hop_count ASC, created_at ASC, relay_id ASC")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_relay(row) for row in rows]

    async def list_employee_window_for_miner(
        self,
        employee_id: str,
        since: datetime,
        until: datetime,
        *,
        cutoff_at: datetime,
        allowed_unclaimed_relay_ids: set[str] | frozenset[str] | None = None,
        limit: int = 100,
    ) -> list[WindowRelayItem]:
        """后台全域只读：按时间窗与冻结边界拉取员工收发交互，并附带已认领事件 ID 列表。"""
        if not employee_id or not employee_id.strip():
            raise ValueError("employee_id 不能为空")
        if not 1 <= int(limit) <= 500:
            raise ValueError("limit 必须在 1..500 之间")
        since_naive = to_mysql_utc_naive(since)
        effective_until = min(to_mysql_utc_naive(until), to_mysql_utc_naive(cutoff_at))
        if effective_until < since_naive:
            return []

        sql = [
            f"SELECT {_RELAY_COLUMNS} FROM wisp_relays r",
            "WHERE (r.from_employee_id = %s OR r.to_employee_id = %s)",
            "AND r.created_at >= %s AND r.created_at <= %s",
        ]
        params: list[Any] = [employee_id, employee_id, since_naive, effective_until]
        if allowed_unclaimed_relay_ids is not None:
            if not allowed_unclaimed_relay_ids:
                sql.append("AND EXISTS (SELECT 1 FROM wisp_event_items ei WHERE ei.relay_id = r.relay_id)")
            else:
                validated_ids = sorted(
                    {ensure_uuid_v4(rid, field_name="allowed_unclaimed_relay_id") for rid in allowed_unclaimed_relay_ids}
                )
                placeholders = ",".join(["%s"] * len(validated_ids))
                sql.append(
                    f"AND (EXISTS (SELECT 1 FROM wisp_event_items ei WHERE ei.relay_id = r.relay_id) "
                    f"OR r.relay_id IN ({placeholders}))"
                )
                params.extend(validated_ids)
        sql.append("ORDER BY r.created_at ASC, r.relay_id ASC LIMIT %s")
        params.append(int(limit))

        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
                relays = [_row_to_relay(row) for row in rows]
                if not relays:
                    return []
                relay_ids = [r.relay_id for r in relays]
                placeholders = ",".join(["%s"] * len(relay_ids))
                await cur.execute(
                    f"SELECT relay_id, event_id FROM wisp_event_items WHERE relay_id IN ({placeholders}) "
                    "ORDER BY claimed_at ASC, event_id ASC",
                    tuple(relay_ids),
                )
                claim_rows = await cur.fetchall()

        claimed_map: dict[str, list[str]] = {}
        for rid, eid in claim_rows:
            claimed_map.setdefault(rid, []).append(eid)
        return [
            WindowRelayItem(
                relay=relay,
                direction="outbound" if relay.from_employee_id == employee_id else "inbound",
                claimed_event_ids=tuple(claimed_map.get(relay.relay_id, ())),
            )
            for relay in relays
        ]

    async def list_for_owner_readonly(
        self,
        owner_employee_id: str,
        *,
        direction: Literal["all", "inbound", "outbound"] = "all",
        status_filter: RelayStatus | None = None,
        query: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 30,
    ) -> list[RelayRecord]:
        """冻结分身只读：查询本人全部方向与 5 态（含 closed）交互记录。"""
        if status_filter is not None and status_filter not in VALID_RELAY_STATUSES:
            raise ValueError(f"非法协同状态：{status_filter}")
        safe_limit = max(1, min(int(limit), 200))
        if direction == "inbound":
            scope_sql = "to_employee_id = %s"
            params: list[Any] = [owner_employee_id]
        elif direction == "outbound":
            scope_sql = "from_employee_id = %s"
            params = [owner_employee_id]
        elif direction == "all":
            scope_sql = "(from_employee_id = %s OR to_employee_id = %s)"
            params = [owner_employee_id, owner_employee_id]
        else:
            raise ValueError(f"非法查询方向：{direction}")

        sql = [f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE {scope_sql}"]
        if status_filter is not None:
            sql.append("AND status = %s")
            params.append(status_filter)
        if query and query.strip():
            pattern = f"%{query.strip()}%"
            sql.append("AND (summary LIKE %s OR COALESCE(reply_summary, '') LIKE %s)")
            params.extend([pattern, pattern])
        if since is not None:
            sql.append("AND created_at >= %s")
            params.append(to_mysql_utc_naive(since))
        if until is not None:
            sql.append("AND created_at <= %s")
            params.append(to_mysql_utc_naive(until))
        sql.append("ORDER BY created_at DESC, relay_id DESC LIMIT %s")
        params.append(safe_limit)
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(" ".join(sql), tuple(params))
                rows = await cur.fetchall()
        return [_row_to_relay(row) for row in rows]

    async def get_by_id_for_miner(self, relay_id: str) -> RelayRecord | None:
        """后台全域只读：按 relay_id 精确查询单条交互记录。"""
        rid = ensure_uuid_v4(relay_id, field_name="relay_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_RELAY_COLUMNS} FROM wisp_relays WHERE relay_id = %s",
                    (rid,),
                )
                row = await cur.fetchone()
        return _row_to_relay(row) if row else None

    async def list_by_ids_for_miner(self, relay_ids: Sequence[str]) -> list[RelayRecord]:
        """后台全域只读：按 ID 集合分批读取交互记录并按时间正序返回。"""
        validated = list(dict.fromkeys(ensure_uuid_v4(rid, field_name="relay_id") for rid in relay_ids))
        if not validated:
            return []
        collected: list[RelayRecord] = []
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for start in range(0, len(validated), 500):
                    chunk = validated[start : start + 500]
                    placeholders = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        f"SELECT {_RELAY_COLUMNS} FROM wisp_relays "
                        f"WHERE relay_id IN ({placeholders})",
                        tuple(chunk),
                    )
                    collected.extend(_row_to_relay(row) for row in await cur.fetchall())
        collected.sort(key=lambda r: (r.created_at, r.relay_id))
        return collected

    async def list_recent_collaborator_ids(
        self,
        employee_id: str,
        *,
        cutoff_at: datetime | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int = 20,
    ) -> list[tuple[str, int, datetime]]:
        """按最近交互时间降序、频次降序、员工 ID 升序查询近期协作同事（排除本人，严守 cutoff_at 与白名单）。"""
        anchor = employee_id.strip()
        if not anchor:
            raise ValueError("employee_id 不能为空")
        safe_limit = max(1, min(int(limit), 100))
        norm_allowed: list[str] | None = None
        if allowed_ids is not None:
            seen: set[str] = set()
            norm_allowed = []
            for raw in allowed_ids:
                cleaned = str(raw).strip()
                if cleaned and cleaned != anchor and cleaned not in seen:
                    seen.add(cleaned)
                    norm_allowed.append(cleaned)
            if not norm_allowed:
                return []

        cutoff_naive = to_mysql_utc_naive(cutoff_at) if cutoff_at is not None else None
        chunks: list[list[str] | None] = (
            [None]
            if norm_allowed is None
            else [norm_allowed[start : start + 500] for start in range(0, len(norm_allowed), 500)]
        )
        merged: dict[str, tuple[int, datetime]] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for chunk in chunks:
                    sql = [
                        "SELECT",
                        "  CASE WHEN from_employee_id = %s THEN to_employee_id ELSE from_employee_id END AS collaborator_id,",
                        "  COUNT(*) AS interaction_count,",
                        "  MAX(created_at) AS last_interaction_at",
                        "FROM wisp_relays",
                        "WHERE (from_employee_id = %s OR to_employee_id = %s)",
                        "AND from_employee_id <> to_employee_id",
                    ]
                    params: list[Any] = [anchor, anchor, anchor]
                    if cutoff_naive is not None:
                        sql.append("AND created_at <= %s")
                        params.append(cutoff_naive)
                    if chunk is not None:
                        placeholders = ",".join(["%s"] * len(chunk))
                        sql.append(
                            "AND (CASE WHEN from_employee_id = %s THEN to_employee_id ELSE from_employee_id END) "
                            f"IN ({placeholders})"
                        )
                        params.append(anchor)
                        params.extend(chunk)
                    sql.append("GROUP BY collaborator_id")
                    sql.append("ORDER BY last_interaction_at DESC, interaction_count DESC, collaborator_id ASC")
                    if chunk is None:
                        sql.append("LIMIT %s")
                        params.append(safe_limit)
                    await cur.execute(" ".join(sql), tuple(params))
                    for collab_id, cnt, last_dt in await cur.fetchall():
                        cid = str(collab_id)
                        if cid == anchor:
                            continue
                        dt = ensure_utc_datetime(last_dt)
                        assert dt is not None
                        prev = merged.get(cid)
                        if prev is None:
                            merged[cid] = (int(cnt), dt)
                        else:
                            merged[cid] = (prev[0] + int(cnt), max(prev[1], dt))

        ordered = [(cid, cnt, dt) for cid, (cnt, dt) in merged.items()]
        ordered.sort(key=lambda item: item[0])
        ordered.sort(key=lambda item: (item[2], item[1]), reverse=True)
        return ordered[:safe_limit]
