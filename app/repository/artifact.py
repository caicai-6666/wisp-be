"""wisp_artifacts 异步仓储：登记默认隔离态、本人隔离读取、审批放行与逻辑撤回。"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ArtifactApprovalStatus,
    ArtifactRecord,
    ArtifactSensitivity,
    ConflictError,
    NotFoundError,
    PolicyViolationError,
    VALID_APPROVAL_STATUSES,
    VALID_SENSITIVITY_LEVELS,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_ARTIFACT_COLUMNS = (
    "artifact_id, employee_id, storage_uri, filename, mime_type, size_bytes, "
    "sha256, sensitivity_level, approval_status, withdrawn_at, created_at, updated_at"
)


def _row_to_artifact(row: Sequence[Any]) -> ArtifactRecord:
    return ArtifactRecord(
        artifact_id=row[0],
        employee_id=row[1],
        storage_uri=row[2],
        filename=row[3],
        mime_type=row[4],
        size_bytes=int(row[5]),
        sha256=row[6],
        sensitivity_level=row[7],
        approval_status=row[8],
        withdrawn_at=ensure_utc_datetime(row[9]),
        created_at=ensure_utc_datetime(row[10]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[11]),  # type: ignore[arg-type]
    )


class ArtifactRepository:
    """上传原件元数据与 Sealed Holding Area 隔离状态仓储。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def register(
        self,
        *,
        owner_employee_id: str,
        storage_uri: str,
        filename: str,
        mime_type: str,
        size_bytes: int,
        sha256: str,
        sensitivity_level: ArtifactSensitivity = "unclassified",
        artifact_id: str | None = None,
    ) -> ArtifactRecord:
        """新上传原件强制进入 approval_status='pending' 隔离态。"""
        if sensitivity_level not in VALID_SENSITIVITY_LEVELS:
            raise ValueError(f"非法敏感等级：{sensitivity_level}")
        if size_bytes < 0:
            raise ValueError("size_bytes 不能为负数")
        if not _SHA256_RE.fullmatch(sha256):
            raise ValueError("sha256 必须是 64 位小写十六进制字符串")
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id") if artifact_id else new_uuid_v4()
        async with self.db.transaction() as cur:
            await cur.execute(
                f"INSERT INTO wisp_artifacts ({_ARTIFACT_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'pending', NULL, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                (
                    aid,
                    owner_employee_id,
                    storage_uri,
                    filename,
                    mime_type,
                    size_bytes,
                    sha256,
                    sensitivity_level,
                ),
            )
            await cur.execute(
                f"SELECT {_ARTIFACT_COLUMNS} FROM wisp_artifacts WHERE artifact_id = %s",
                (aid,),
            )
            row = await cur.fetchone()
        assert row is not None
        return _row_to_artifact(row)

    async def get_for_owner(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        include_withdrawn: bool = False,
    ) -> ArtifactRecord | None:
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        sql = f"SELECT {_ARTIFACT_COLUMNS} FROM wisp_artifacts WHERE artifact_id = %s AND employee_id = %s"
        if not include_withdrawn:
            sql += " AND withdrawn_at IS NULL"
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (aid, owner_employee_id))
                row = await cur.fetchone()
        return _row_to_artifact(row) if row else None

    async def list_for_owner(
        self,
        *,
        owner_employee_id: str,
        include_withdrawn: bool = False,
        limit: int = 50,
    ) -> list[ArtifactRecord]:
        safe_limit = max(1, min(int(limit), 200))
        sql = f"SELECT {_ARTIFACT_COLUMNS} FROM wisp_artifacts WHERE employee_id = %s"
        if not include_withdrawn:
            sql += " AND withdrawn_at IS NULL"
        sql += " ORDER BY created_at DESC, artifact_id DESC LIMIT %s"
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (owner_employee_id, safe_limit))
                rows = await cur.fetchall()
        return [_row_to_artifact(row) for row in rows]

    async def update_approval_status(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        target_status: ArtifactApprovalStatus,
    ) -> ArtifactRecord:
        """按可信归属更新审批状态（pending → approved/rejected）；人类审批 RBAC 权限由上层可信服务层判定。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        if target_status not in VALID_APPROVAL_STATUSES or target_status == "pending":
            raise PolicyViolationError("invalid_approval_transition", "审批目标状态仅允许 approved 或 rejected。")
        async with self.db.transaction() as cur:
            await cur.execute(
                "SELECT approval_status, withdrawn_at FROM wisp_artifacts "
                "WHERE artifact_id = %s AND employee_id = %s FOR UPDATE",
                (aid, owner_employee_id),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("artifact_not_found", "原件不存在或无权限操作。")
            if current[1] is not None:
                raise PolicyViolationError("artifact_withdrawn", "原件已撤回，禁止变更审批状态。")
            if current[0] != "pending":
                raise ConflictError("artifact_approval_conflict", "原件已处于审批终态，无法重复流转。")
            await cur.execute(
                "UPDATE wisp_artifacts SET approval_status = %s, updated_at = UTC_TIMESTAMP(6) "
                "WHERE artifact_id = %s AND employee_id = %s AND approval_status = 'pending' AND withdrawn_at IS NULL",
                (target_status, aid, owner_employee_id),
            )
            if cur.rowcount != 1:
                raise ConflictError("artifact_approval_conflict", "审批状态并发变更，请重试。")
            await cur.execute(
                f"SELECT {_ARTIFACT_COLUMNS} FROM wisp_artifacts WHERE artifact_id = %s AND employee_id = %s",
                (aid, owner_employee_id),
            )
            row = await cur.fetchone()
        assert row is not None
        return _row_to_artifact(row)

    async def withdraw(self, *, owner_employee_id: str, artifact_id: str) -> tuple[ArtifactRecord, bool]:
        """本人逻辑撤回（幂等：重复撤回返回 no_change=True）。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_ARTIFACT_COLUMNS} FROM wisp_artifacts "
                "WHERE artifact_id = %s AND employee_id = %s FOR UPDATE",
                (aid, owner_employee_id),
            )
            row = await cur.fetchone()
            if row is None:
                raise NotFoundError("artifact_not_found", "原件不存在或无权限操作。")
            if row[9] is not None:
                return _row_to_artifact(row), True
            await cur.execute(
                "UPDATE wisp_artifacts SET withdrawn_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                "WHERE artifact_id = %s AND employee_id = %s AND withdrawn_at IS NULL",
                (aid, owner_employee_id),
            )
            await cur.execute(
                f"SELECT {_ARTIFACT_COLUMNS} FROM wisp_artifacts WHERE artifact_id = %s",
                (aid,),
            )
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_artifact(updated), False
