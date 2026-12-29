"""wisp_artifacts 异步仓储：透明度（private/shareable）、公开检索、删除墓碑与引用锁校验。"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ArtifactRecord,
    ArtifactRenderStatus,
    ArtifactSensitivity,
    ArtifactVisibility,
    NotFoundError,
    PolicyViolationError,
    VALID_ARTIFACT_RENDER_STATUSES,
    VALID_ARTIFACT_VISIBILITIES,
    VALID_SENSITIVITY_LEVELS,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
    to_mysql_utc_naive,
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_ARTIFACT_SELECT = (
    "SELECT a.artifact_id, a.employee_id, a.storage_uri, a.filename, a.mime_type, "
    "a.size_bytes, a.sha256, a.sensitivity_level, a.visibility, "
    "a.render_status, a.rendered_storage_uri, a.rendered_mime_type, a.rendered_size_bytes, "
    "a.rendered_sha256, a.rendered_page_count, a.render_workflow_id, a.render_gap_id, "
    "a.render_error_code, a.rendered_at, "
    "a.withdrawn_at, a.created_at, a.updated_at, "
    "COALESCE(e.display_name, ''), COALESCE(e.department, '') "
    "FROM wisp_artifacts a "
    "LEFT JOIN wisp_employees e ON e.employee_id = a.employee_id"
)
_ARTIFACT_INSERT_COLUMNS = (
    "artifact_id, employee_id, storage_uri, filename, mime_type, size_bytes, "
    "sha256, sensitivity_level, visibility, withdrawn_at, created_at, updated_at"
)


def _escape_like(keyword: str) -> str:
    return keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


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
        visibility=row[8],
        withdrawn_at=ensure_utc_datetime(row[19]),
        created_at=ensure_utc_datetime(row[20]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[21]),  # type: ignore[arg-type]
        owner_display_name=str(row[22] or ""),
        owner_department=str(row[23] or ""),
        render_status=row[9] or "skipped",
        rendered_storage_uri=row[10],
        rendered_mime_type=row[11],
        rendered_size_bytes=int(row[12]) if row[12] is not None else None,
        rendered_sha256=row[13],
        rendered_page_count=int(row[14]) if row[14] is not None else None,
        render_workflow_id=row[15],
        render_gap_id=row[16],
        render_error_code=row[17],
        rendered_at=ensure_utc_datetime(row[18]),
    )


class ArtifactRepository:
    """上传原件元数据、透明度（隐藏/公开）与删除墓碑仓储。"""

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
        visibility: ArtifactVisibility = "private",
        artifact_id: str | None = None,
    ) -> ArtifactRecord:
        """登记上传原件，默认 visibility='private'（隐藏）。"""
        if sensitivity_level not in VALID_SENSITIVITY_LEVELS:
            raise ValueError(f"非法敏感等级：{sensitivity_level}")
        if visibility not in VALID_ARTIFACT_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        if size_bytes < 0:
            raise ValueError("size_bytes 不能为负数")
        if not _SHA256_RE.fullmatch(sha256):
            raise ValueError("sha256 必须是 64 位小写十六进制字符串")
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id") if artifact_id else new_uuid_v4()
        async with self.db.transaction() as cur:
            await cur.execute(
                f"INSERT INTO wisp_artifacts ({_ARTIFACT_INSERT_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                (
                    aid,
                    owner_employee_id,
                    storage_uri,
                    filename,
                    mime_type,
                    size_bytes,
                    sha256,
                    sensitivity_level,
                    visibility,
                ),
            )
            await cur.execute(
                f"{_ARTIFACT_SELECT} WHERE a.artifact_id = %s",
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
        sql = f"{_ARTIFACT_SELECT} WHERE a.artifact_id = %s AND a.employee_id = %s"
        if not include_withdrawn:
            sql += " AND a.withdrawn_at IS NULL"
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (aid, owner_employee_id))
                row = await cur.fetchone()
        return _row_to_artifact(row) if row else None

    async def get_accessible_for_reader(
        self,
        *,
        reader_employee_id: str,
        artifact_id: str,
    ) -> ArtifactRecord | None:
        """读取权限校验：本人未删除 OR 任意同事 visibility='shareable' 且未删除。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"{_ARTIFACT_SELECT} "
                    "WHERE a.artifact_id = %s AND a.withdrawn_at IS NULL "
                    "AND (a.employee_id = %s OR a.visibility = 'shareable')",
                    (aid, reader_employee_id),
                )
                row = await cur.fetchone()
        return _row_to_artifact(row) if row else None

    async def list_accessible_by_ids(
        self,
        *,
        reader_employee_id: str,
        artifact_ids: Sequence[str],
        others_only: bool = False,
    ) -> dict[str, ArtifactRecord]:
        """按 UUID v4 集合批量实时回查可访问的未删除原件（others_only=True 时仅返他人公开原件）。"""
        unique_ids = sorted(dict.fromkeys(ensure_uuid_v4(aid, field_name="artifact_id") for aid in artifact_ids))
        if not unique_ids:
            return {}
        scope_sql = (
            "AND a.employee_id <> %s AND a.visibility = 'shareable'"
            if others_only
            else "AND (a.employee_id = %s OR a.visibility = 'shareable')"
        )
        result: dict[str, ArtifactRecord] = {}
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                for start in range(0, len(unique_ids), 500):
                    chunk = unique_ids[start : start + 500]
                    placeholders = ",".join(["%s"] * len(chunk))
                    await cur.execute(
                        f"{_ARTIFACT_SELECT} "
                        f"WHERE a.artifact_id IN ({placeholders}) AND a.withdrawn_at IS NULL {scope_sql}",
                        (*chunk, reader_employee_id),
                    )
                    for row in await cur.fetchall():
                        rec = _row_to_artifact(row)
                        result[rec.artifact_id] = rec
        return result

    async def get_public_by_id(self, artifact_id: str) -> ArtifactRecord | None:
        """仅返回未删除且公开（shareable）的原件元数据（供协同投递/回执显示文件名）。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"{_ARTIFACT_SELECT} "
                    "WHERE a.artifact_id = %s AND a.withdrawn_at IS NULL AND a.visibility = 'shareable'",
                    (aid,),
                )
                row = await cur.fetchone()
        return _row_to_artifact(row) if row else None

    async def list_for_owner(
        self,
        *,
        owner_employee_id: str,
        include_withdrawn: bool = False,
        visibility: ArtifactVisibility | None = None,
        limit: int = 50,
    ) -> list[ArtifactRecord]:
        if visibility is not None and visibility not in VALID_ARTIFACT_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        safe_limit = max(1, min(int(limit), 200))
        conditions = ["a.employee_id = %s"]
        params: list[Any] = [owner_employee_id]
        if not include_withdrawn:
            conditions.append("a.withdrawn_at IS NULL")
        if visibility is not None:
            conditions.append("a.visibility = %s")
            params.append(visibility)
        params.append(safe_limit)
        sql = (
            f"{_ARTIFACT_SELECT} WHERE {' AND '.join(conditions)} "
            "ORDER BY a.created_at DESC, a.artifact_id DESC LIMIT %s"
        )
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, tuple(params))
                rows = await cur.fetchall()
        return [_row_to_artifact(row) for row in rows]

    async def list_public(
        self,
        *,
        query: str | None = None,
        owner_name: str | None = None,
        owner_employee_id: str | None = None,
        limit: int = 30,
    ) -> list[ArtifactRecord]:
        """方案 B 全公司公开文件检索：强制 visibility='shareable' AND withdrawn_at IS NULL。"""
        safe_limit = max(1, min(int(limit), 100))
        conditions = ["a.visibility = 'shareable'", "a.withdrawn_at IS NULL"]
        params: list[Any] = []
        if query is not None and query.strip():
            pattern = f"%{_escape_like(query.strip().lower())}%"
            conditions.append("LOWER(a.filename) LIKE %s ESCAPE '\\\\'")
            params.append(pattern)
        if owner_employee_id is not None and owner_employee_id.strip():
            conditions.append("a.employee_id = %s")
            params.append(owner_employee_id.strip())
        if owner_name is not None and owner_name.strip():
            name_pattern = f"%{_escape_like(owner_name.strip().lower())}%"
            conditions.append(
                "(LOWER(e.display_name) LIKE %s ESCAPE '\\\\' "
                "OR EXISTS ("
                "SELECT 1 FROM JSON_TABLE(COALESCE(e.aliases_json, JSON_ARRAY()), '$[*]' "
                "COLUMNS (alias VARCHAR(128) PATH '$')) AS jt "
                "WHERE LOWER(jt.alias) LIKE %s ESCAPE '\\\\'"
                "))"
            )
            params.extend((name_pattern, name_pattern))
        params.append(safe_limit)
        sql = (
            "SELECT a.artifact_id, a.employee_id, a.storage_uri, a.filename, a.mime_type, "
            "a.size_bytes, a.sha256, a.sensitivity_level, a.visibility, "
            "a.render_status, a.rendered_storage_uri, a.rendered_mime_type, a.rendered_size_bytes, "
            "a.rendered_sha256, a.rendered_page_count, a.render_workflow_id, a.render_gap_id, "
            "a.render_error_code, a.rendered_at, "
            "a.withdrawn_at, a.created_at, a.updated_at, e.display_name, e.department "
            "FROM wisp_artifacts a "
            "INNER JOIN wisp_employees e ON e.employee_id = a.employee_id "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY a.updated_at DESC, a.artifact_id DESC LIMIT %s"
        )
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, tuple(params))
                rows = await cur.fetchall()
        return [_row_to_artifact(row) for row in rows]

    async def list_all_sealed_or_sensitive_for_owner(
        self,
        *,
        owner_employee_id: str,
        page_size: int = 200,
    ) -> list[ArtifactRecord]:
        """键集分页全量返回员工未删除的隐藏（private）或敏感（sensitive）原件（无 200 条截断）。"""
        safe_page_size = max(1, min(int(page_size), 500))
        results: list[ArtifactRecord] = []
        cursor_created: Any = None
        cursor_id: str | None = None
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                while True:
                    if cursor_created is None:
                        await cur.execute(
                            f"{_ARTIFACT_SELECT} "
                            "WHERE a.employee_id = %s AND a.withdrawn_at IS NULL "
                            "AND (a.sensitivity_level = 'sensitive' OR a.visibility = 'private') "
                            "ORDER BY a.created_at ASC, a.artifact_id ASC LIMIT %s",
                            (owner_employee_id, safe_page_size),
                        )
                    else:
                        await cur.execute(
                            f"{_ARTIFACT_SELECT} "
                            "WHERE a.employee_id = %s AND a.withdrawn_at IS NULL "
                            "AND (a.sensitivity_level = 'sensitive' OR a.visibility = 'private') "
                            "AND (a.created_at > %s OR (a.created_at = %s AND a.artifact_id > %s)) "
                            "ORDER BY a.created_at ASC, a.artifact_id ASC LIMIT %s",
                            (owner_employee_id, cursor_created, cursor_created, cursor_id, safe_page_size),
                        )
                    rows = await cur.fetchall()
                    if not rows:
                        break
                    page = [_row_to_artifact(row) for row in rows]
                    results.extend(page)
                    if len(page) < safe_page_size:
                        break
                    last = page[-1]
                    cursor_created = to_mysql_utc_naive(last.created_at)
                    cursor_id = last.artifact_id
        return results

    async def list_all_accessible_for_reader(
        self,
        *,
        reader_employee_id: str,
        page_size: int = 200,
    ) -> list[ArtifactRecord]:
        """键集分页全量返回当前员工未删除原件及全公司未删除公开（shareable）原件（无 200 条截断，绝不碰他人 private）。"""
        safe_page_size = max(1, min(int(page_size), 500))
        results: list[ArtifactRecord] = []
        cursor_created: Any = None
        cursor_id: str | None = None
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                while True:
                    if cursor_created is None:
                        await cur.execute(
                            f"{_ARTIFACT_SELECT} "
                            "WHERE a.withdrawn_at IS NULL "
                            "AND (a.employee_id = %s OR a.visibility = 'shareable') "
                            "ORDER BY a.created_at ASC, a.artifact_id ASC LIMIT %s",
                            (reader_employee_id, safe_page_size),
                        )
                    else:
                        await cur.execute(
                            f"{_ARTIFACT_SELECT} "
                            "WHERE a.withdrawn_at IS NULL "
                            "AND (a.employee_id = %s OR a.visibility = 'shareable') "
                            "AND (a.created_at > %s OR (a.created_at = %s AND a.artifact_id > %s)) "
                            "ORDER BY a.created_at ASC, a.artifact_id ASC LIMIT %s",
                            (
                                reader_employee_id,
                                cursor_created,
                                cursor_created,
                                cursor_id,
                                safe_page_size,
                            ),
                        )
                    rows = await cur.fetchall()
                    if not rows:
                        break
                    page = [_row_to_artifact(row) for row in rows]
                    results.extend(page)
                    if len(page) < safe_page_size:
                        break
                    last = page[-1]
                    cursor_created = to_mysql_utc_naive(last.created_at)
                    cursor_id = last.artifact_id
        return results

    async def update_visibility(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        visibility: ArtifactVisibility,
    ) -> ArtifactRecord:
        """本人一键切换原件透明度（private <-> shareable），已删除或非本人拒绝。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        if visibility not in VALID_ARTIFACT_VISIBILITIES:
            raise ValueError(f"非法可见性：{visibility}")
        async with self.db.transaction() as cur:
            await cur.execute(
                "SELECT visibility, withdrawn_at FROM wisp_artifacts "
                "WHERE artifact_id = %s AND employee_id = %s FOR UPDATE",
                (aid, owner_employee_id),
            )
            current = await cur.fetchone()
            if current is None or current[1] is not None:
                raise NotFoundError("artifact_not_found", "原件不存在、已删除或无权限操作。")
            if current[0] != visibility:
                await cur.execute(
                    "UPDATE wisp_artifacts SET visibility = %s, updated_at = UTC_TIMESTAMP(6) "
                    "WHERE artifact_id = %s AND employee_id = %s AND withdrawn_at IS NULL",
                    (visibility, aid, owner_employee_id),
                )
            await cur.execute(
                f"{_ARTIFACT_SELECT} WHERE a.artifact_id = %s AND a.employee_id = %s",
                (aid, owner_employee_id),
            )
            row = await cur.fetchone()
        assert row is not None
        return _row_to_artifact(row)

    async def update_render_state(
        self,
        *,
        owner_employee_id: str,
        artifact_id: str,
        render_status: ArtifactRenderStatus,
        rendered_storage_uri: str | None = None,
        rendered_mime_type: str | None = None,
        rendered_size_bytes: int | None = None,
        rendered_sha256: str | None = None,
        rendered_page_count: int | None = None,
        render_workflow_id: str | None = None,
        render_gap_id: str | None = None,
        render_error_code: str | None = None,
        mark_rendered_now: bool = False,
    ) -> ArtifactRecord | None:
        """更新原件渲染转换状态与双轨渲染元数据；若原件已被并发删除则返回 None。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        if render_status not in VALID_ARTIFACT_RENDER_STATUSES:
            raise ValueError(f"非法渲染状态：{render_status}")
        if rendered_sha256 is not None and not _SHA256_RE.fullmatch(rendered_sha256):
            raise ValueError("rendered_sha256 必须是 64 位小写十六进制字符串")
        if rendered_size_bytes is not None and (
            isinstance(rendered_size_bytes, bool)
            or not isinstance(rendered_size_bytes, int)
            or rendered_size_bytes < 0
        ):
            raise ValueError("rendered_size_bytes 不能为负数")
        if rendered_page_count is not None and (
            isinstance(rendered_page_count, bool)
            or not isinstance(rendered_page_count, int)
            or rendered_page_count < 0
        ):
            raise ValueError("rendered_page_count 不能为负数")

        rendered_at_expr = "UTC_TIMESTAMP(6)" if mark_rendered_now else "NULL"
        async with self.db.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_artifacts "
                "SET render_status = %s, "
                "rendered_storage_uri = %s, "
                "rendered_mime_type = %s, "
                "rendered_size_bytes = %s, "
                "rendered_sha256 = %s, "
                "rendered_page_count = %s, "
                "render_workflow_id = %s, "
                "render_gap_id = %s, "
                "render_error_code = %s, "
                f"rendered_at = {rendered_at_expr}, "
                "updated_at = UTC_TIMESTAMP(6) "
                "WHERE artifact_id = %s AND employee_id = %s AND withdrawn_at IS NULL",
                (
                    render_status,
                    rendered_storage_uri,
                    rendered_mime_type,
                    rendered_size_bytes,
                    rendered_sha256,
                    rendered_page_count,
                    render_workflow_id,
                    render_gap_id,
                    render_error_code,
                    aid,
                    owner_employee_id,
                ),
            )
            if cur.rowcount == 0:
                return None
            await cur.execute(
                f"{_ARTIFACT_SELECT} WHERE a.artifact_id = %s AND a.employee_id = %s AND a.withdrawn_at IS NULL",
                (aid, owner_employee_id),
            )
            row = await cur.fetchone()
        return _row_to_artifact(row) if row else None

    async def mark_deleted(self, *, owner_employee_id: str, artifact_id: str) -> tuple[ArtifactRecord, bool]:
        """本人标记原件删除墓碑（幂等：已删除返回 no_change=True）。"""
        aid = ensure_uuid_v4(artifact_id, field_name="artifact_id")
        async with self.db.transaction() as cur:
            await cur.execute(
                "SELECT withdrawn_at FROM wisp_artifacts "
                "WHERE artifact_id = %s AND employee_id = %s FOR UPDATE",
                (aid, owner_employee_id),
            )
            current = await cur.fetchone()
            if current is None:
                raise NotFoundError("artifact_not_found", "原件不存在或无权限操作。")
            no_change = current[0] is not None
            if not no_change:
                await cur.execute(
                    "UPDATE wisp_artifacts SET withdrawn_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                    "WHERE artifact_id = %s AND employee_id = %s AND withdrawn_at IS NULL",
                    (aid, owner_employee_id),
                )
            await cur.execute(
                f"{_ARTIFACT_SELECT} WHERE a.artifact_id = %s AND a.employee_id = %s",
                (aid, owner_employee_id),
            )
            updated = await cur.fetchone()
        assert updated is not None
        return _row_to_artifact(updated), no_change

    @staticmethod
    async def lock_shareable_artifacts_in_tx(
        cur: Any,
        *,
        owner_employee_id: str,
        artifact_ids: Sequence[str],
    ) -> list[str]:
        """同事务按 artifact_id ASC 加 FOR SHARE 锁校验所引原件全部属于本人、未删除且已公开。"""
        if not artifact_ids:
            return []
        sanitized = sorted({ensure_uuid_v4(aid, field_name="cited_artifact_id") for aid in artifact_ids})
        placeholders = ",".join(["%s"] * len(sanitized))
        await cur.execute(
            f"SELECT artifact_id, employee_id, visibility, withdrawn_at FROM wisp_artifacts "
            f"WHERE artifact_id IN ({placeholders}) "
            "ORDER BY artifact_id ASC FOR SHARE",
            tuple(sanitized),
        )
        rows = await cur.fetchall()
        if len(rows) != len(sanitized):
            raise PolicyViolationError(
                "cited_artifact_invalid",
                "所引原件必须全部属于本人、未删除且已设为公开（shareable）。",
            )
        for _aid, emp_id, vis, withdrawn_at in rows:
            if emp_id != owner_employee_id or vis != "shareable" or withdrawn_at is not None:
                raise PolicyViolationError(
                    "cited_artifact_invalid",
                    "所引原件必须全部属于本人、未删除且已设为公开（shareable）。",
                )
        return sanitized
