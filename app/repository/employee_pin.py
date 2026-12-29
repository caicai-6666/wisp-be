"""wisp_employee_pins 异步仓储：严格 ASCII 6 位 PIN HMAC 摘要、原子签发/幂等与一次性 PIN 核销。"""

from __future__ import annotations

import hashlib
import hmac
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from asyncmy.errors import IntegrityError

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    EmployeePinRecord,
    EmployeeRecord,
    NotFoundError,
    dump_json_list,
    ensure_utc_datetime,
    new_uuid_v4,
)

from .employee import _EMPLOYEE_COLUMNS, _EMPLOYEE_INSERT_COLUMNS, _row_to_employee

# 严格限定原始 6 位 ASCII 数字，拒绝前导/尾随空白、换行及全角/非 ASCII 数字，保留前导零。
PIN_PATTERN = re.compile(r"\A[0-9]{6}\Z")
_PIN_HMAC_DOMAIN = "wisp-pin:v1:"

_PIN_COLUMNS = (
    "pin_id, employee_id, pin_hash, one_time, expires_at, used_at, revoked_at, created_at, updated_at"
)


@dataclass(frozen=True)
class ProvisionPinResult:
    """单事务原子签发结果（不含明文 PIN）。"""

    employee: EmployeeRecord
    pin_record: EmployeePinRecord
    deduplicated: bool
    created_employee: bool


def compute_pin_hash(*, secret_key: str, pin: str) -> str:
    """计算原始 6 位 ASCII 数字 PIN 的服务端 HMAC-SHA256 摘要（严禁 strip、落库或打印明文）。"""
    if not secret_key:
        raise ValueError("AUTH_SECRET_KEY 未配置，无法计算 PIN 摘要。")
    if not isinstance(pin, str) or PIN_PATTERN.fullmatch(pin) is None:
        raise ValueError("PIN 码必须为原始 6 位 ASCII 数字。")
    message = f"{_PIN_HMAC_DOMAIN}{pin}".encode("utf-8")
    return hmac.new(secret_key.encode("utf-8"), message, hashlib.sha256).hexdigest()


def _row_to_pin(row: Sequence[Any]) -> EmployeePinRecord:
    return EmployeePinRecord(
        pin_id=row[0],
        employee_id=row[1],
        pin_hash=row[2],
        one_time=bool(row[3]),
        expires_at=ensure_utc_datetime(row[4]),
        used_at=ensure_utc_datetime(row[5]),
        revoked_at=ensure_utc_datetime(row[6]),
        created_at=ensure_utc_datetime(row[7]),  # type: ignore[arg-type]
        updated_at=ensure_utc_datetime(row[8]),  # type: ignore[arg-type]
    )


def _to_naive_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _expiry_matches(existing: EmployeePinRecord, expires_hours: int | None) -> bool:
    if expires_hours is None:
        return existing.expires_at is None
    if existing.expires_at is None:
        return False
    actual_seconds = (existing.expires_at - existing.created_at).total_seconds()
    return abs(actual_seconds - expires_hours * 3600) <= 5.0


class EmployeePinRepository:
    """员工 6 位纯数字 PIN 码摘要仓储。"""

    def __init__(self, db: MySQLResource) -> None:
        self.db = db

    async def create_pin(
        self,
        *,
        employee_id: str,
        pin_hash: str,
        one_time: bool = False,
        expires_at: datetime | None = None,
        revoke_existing: bool = False,
    ) -> EmployeePinRecord:
        """为指定员工写入新 PIN 摘要；revoke_existing=True 时同事务吊销旧有效 PIN。"""
        if len(pin_hash) != 64:
            raise ValueError("pin_hash 必须是 64 位十六进制 SHA-256/HMAC 摘要。")
        pin_id = new_uuid_v4()
        expires_utc = _to_naive_utc(expires_at)
        try:
            async with self.db.transaction() as cur:
                await cur.execute(
                    "SELECT employee_id FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                    (employee_id,),
                )
                if await cur.fetchone() is None:
                    raise NotFoundError("employee_not_found", "员工记录不存在。")
                if revoke_existing:
                    await cur.execute(
                        "UPDATE wisp_employee_pins "
                        "SET revoked_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                        "WHERE employee_id = %s AND revoked_at IS NULL AND used_at IS NULL",
                        (employee_id,),
                    )
                await cur.execute(
                    "INSERT INTO wisp_employee_pins "
                    "(pin_id, employee_id, pin_hash, one_time, expires_at, used_at, revoked_at, created_at, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, NULL, NULL, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (pin_id, employee_id, pin_hash, 1 if one_time else 0, expires_utc),
                )
                await cur.execute(
                    f"SELECT {_PIN_COLUMNS} FROM wisp_employee_pins WHERE pin_id = %s",
                    (pin_id,),
                )
                row = await cur.fetchone()
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                raise ConflictError("pin_hash_conflict", "该 PIN 码已被占用，请更换后重试。") from exc
            raise
        assert row is not None
        return _row_to_pin(row)

    async def provision_employee_and_pin(
        self,
        *,
        employee_id: str,
        display_name: str | None = None,
        auth_subject: str | None = None,
        wisp_tree_id: str | None = None,
        aliases: Sequence[str] | None = None,
        department: str | None = None,
        title: str | None = None,
        specified_pin_hash: str | None = None,
        generate_candidate: Callable[[], tuple[str, str]] | None = None,
        on_before_commit: Callable[[str], None] | None = None,
        one_time: bool = False,
        expires_hours: int | None = None,
        revoke_existing: bool = True,
    ) -> tuple[ProvisionPinResult, str | None]:
        """单事务原子创建/按需更新员工并签发或幂等重放 PIN；未指定字段与停用状态绝不覆写。"""
        if specified_pin_hash is None and generate_candidate is None:
            raise ValueError("必须提供 specified_pin_hash 或 generate_candidate。")
        if specified_pin_hash is not None and len(specified_pin_hash) != 64:
            raise ValueError("pin_hash 必须是 64 位十六进制 SHA-256/HMAC 摘要。")
        if expires_hours is not None and expires_hours <= 0:
            raise ValueError("expires_hours 必须为正整数。")

        try:
            async with self.db.transaction() as cur:
                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS}, UTC_TIMESTAMP(6) "
                    "FROM wisp_employees WHERE employee_id = %s FOR UPDATE",
                    (employee_id,),
                )
                emp_row = await cur.fetchone()
                created_employee = False

                if emp_row is None:
                    if not display_name or not display_name.strip():
                        raise ValueError("新建员工时必须提供非空 display_name。")
                    created_employee = True
                    eff_subject = (auth_subject if auth_subject is not None else f"pin|{employee_id}").strip()
                    eff_tree = (wisp_tree_id if wisp_tree_id is not None else f"wisp-tree-{employee_id}").strip()
                    if not eff_subject or not eff_tree:
                        raise ValueError("auth_subject 与 wisp_tree_id 不能为空。")
                    await cur.execute(
                        f"INSERT INTO wisp_employees ({_EMPLOYEE_INSERT_COLUMNS}) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, 0, 'active', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                        (
                            employee_id,
                            display_name.strip(),
                            dump_json_list(list(aliases) if aliases is not None else []),
                            (department or "").strip(),
                            (title or "").strip(),
                            eff_subject,
                            eff_tree,
                        ),
                    )
                    await cur.execute(
                        "SELECT UTC_TIMESTAMP(6)",
                    )
                    db_now = ensure_utc_datetime((await cur.fetchone())[0])
                    assert db_now is not None
                else:
                    existing_emp = _row_to_employee(emp_row[:-1])
                    db_now = ensure_utc_datetime(emp_row[-1])
                    assert db_now is not None
                    # 仅更新调用方显式传入的可选字段，严禁覆写未指定信息或变更 status（保持停用状态）。
                    updates: list[str] = []
                    params: list[Any] = []
                    if display_name is not None:
                        cleaned_name = display_name.strip()
                        if not cleaned_name:
                            raise ValueError("display_name 不能为空。")
                        updates.append("display_name = %s")
                        params.append(cleaned_name)
                    if aliases is not None:
                        updates.append("aliases_json = %s")
                        params.append(dump_json_list(list(aliases)))
                    if department is not None:
                        updates.append("department = %s")
                        params.append(department.strip())
                    if title is not None:
                        updates.append("title = %s")
                        params.append(title.strip())
                    if auth_subject is not None:
                        cleaned_sub = auth_subject.strip()
                        if not cleaned_sub:
                            raise ValueError("auth_subject 不能为空。")
                        updates.append("auth_subject = %s")
                        params.append(cleaned_sub)
                    if wisp_tree_id is not None:
                        cleaned_tree = wisp_tree_id.strip()
                        if not cleaned_tree:
                            raise ValueError("wisp_tree_id 不能为空。")
                        updates.append("wisp_tree_id = %s")
                        params.append(cleaned_tree)
                    if updates:
                        updates.append("updated_at = UTC_TIMESTAMP(6)")
                        params.append(existing_emp.employee_id)
                        await cur.execute(
                            f"UPDATE wisp_employees SET {', '.join(updates)} WHERE employee_id = %s",
                            tuple(params),
                        )

                await cur.execute(
                    f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                    (employee_id,),
                )
                emp_final_row = await cur.fetchone()
                assert emp_final_row is not None
                employee = _row_to_employee(emp_final_row)

                generated_plain: str | None = None
                if specified_pin_hash is not None:
                    await cur.execute(
                        f"SELECT {_PIN_COLUMNS}, UTC_TIMESTAMP(6) "
                        "FROM wisp_employee_pins WHERE pin_hash = %s FOR UPDATE",
                        (specified_pin_hash,),
                    )
                    existing_pin_row = await cur.fetchone()
                    if existing_pin_row is not None:
                        existing_pin = _row_to_pin(existing_pin_row[:9])
                        pin_now = ensure_utc_datetime(existing_pin_row[9])
                        assert pin_now is not None
                        if existing_pin.employee_id != employee_id:
                            raise ConflictError("pin_hash_conflict", "指定 PIN 已被其他员工占用。")
                        is_spent = (
                            existing_pin.used_at is not None
                            or existing_pin.revoked_at is not None
                            or (existing_pin.expires_at is not None and existing_pin.expires_at <= pin_now)
                        )
                        if is_spent:
                            raise ConflictError(
                                "pin_already_spent",
                                "指定 PIN 已使用、已吊销或已过期，不可重新启用。",
                            )
                        if existing_pin.one_time != bool(one_time) or not _expiry_matches(
                            existing_pin, expires_hours
                        ):
                            raise ConflictError(
                                "pin_parameter_mismatch",
                                "指定有效 PIN 已存在但参数不一致，请更换新 PIN。",
                            )
                        if revoke_existing:
                            await cur.execute(
                                "UPDATE wisp_employee_pins "
                                "SET revoked_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                                "WHERE employee_id = %s AND pin_id <> %s "
                                "AND revoked_at IS NULL AND used_at IS NULL",
                                (employee_id, existing_pin.pin_id),
                            )
                        return (
                            ProvisionPinResult(
                                employee=employee,
                                pin_record=existing_pin,
                                deduplicated=True,
                                created_employee=created_employee,
                            ),
                            None,
                        )
                    target_hash = specified_pin_hash
                else:
                    assert generate_candidate is not None
                    target_hash = ""
                    for _ in range(20):
                        cand_plain, cand_hash = generate_candidate()
                        await cur.execute(
                            "SELECT pin_id FROM wisp_employee_pins WHERE pin_hash = %s FOR UPDATE",
                            (cand_hash,),
                        )
                        if await cur.fetchone() is None:
                            generated_plain = cand_plain
                            target_hash = cand_hash
                            break
                    if not target_hash:
                        raise ConflictError("pin_generation_exhausted", "随机 PIN 生成冲突，请重试。")

                if revoke_existing:
                    await cur.execute(
                        "UPDATE wisp_employee_pins "
                        "SET revoked_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                        "WHERE employee_id = %s AND revoked_at IS NULL AND used_at IS NULL",
                        (employee_id,),
                    )
                pin_id = new_uuid_v4()
                expires_utc = (
                    _to_naive_utc(db_now + timedelta(hours=expires_hours))
                    if expires_hours is not None
                    else None
                )
                await cur.execute(
                    "INSERT INTO wisp_employee_pins "
                    "(pin_id, employee_id, pin_hash, one_time, expires_at, used_at, revoked_at, created_at, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, NULL, NULL, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
                    (pin_id, employee_id, target_hash, 1 if one_time else 0, expires_utc),
                )
                await cur.execute(
                    f"SELECT {_PIN_COLUMNS} FROM wisp_employee_pins WHERE pin_id = %s",
                    (pin_id,),
                )
                new_pin_row = await cur.fetchone()
                assert new_pin_row is not None
                # 在事务 COMMIT 前完成随机 PIN 的独占文件落盘与 fsync；写盘失败即整事务回滚。
                if generated_plain is not None and on_before_commit is not None:
                    on_before_commit(generated_plain)
                return (
                    ProvisionPinResult(
                        employee=employee,
                        pin_record=_row_to_pin(new_pin_row),
                        deduplicated=False,
                        created_employee=created_employee,
                    ),
                    generated_plain,
                )
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                msg = str(exc.args[1]) if len(exc.args) > 1 else ""
                if "pin_hash" in msg or "uk_wisp_employee_pins_hash" in msg:
                    raise ConflictError("pin_hash_conflict", "指定 PIN 已被占用，请更换后重试。") from exc
                raise ConflictError("employee_conflict", "认证主体或会话树已被其他员工占用。") from exc
            raise

    async def verify_and_consume_pin(
        self,
        *,
        pin_hash: str,
    ) -> tuple[EmployeePinRecord, EmployeeRecord] | None:
        """InnoDB 事务内按摘要锁行核验；仅在员工 active 且有效时消费 one_time=1 记录。"""
        if len(pin_hash) != 64:
            return None
        async with self.db.transaction() as cur:
            await cur.execute(
                f"SELECT {_PIN_COLUMNS}, UTC_TIMESTAMP(6) "
                "FROM wisp_employee_pins WHERE pin_hash = %s FOR UPDATE",
                (pin_hash,),
            )
            pin_row = await cur.fetchone()
            if pin_row is None:
                return None
            pin = _row_to_pin(pin_row[:9])
            db_now = ensure_utc_datetime(pin_row[9])
            assert db_now is not None
            if pin.revoked_at is not None or pin.used_at is not None:
                return None
            if pin.expires_at is not None and pin.expires_at <= db_now:
                return None

            await cur.execute(
                f"SELECT {_EMPLOYEE_COLUMNS} FROM wisp_employees WHERE employee_id = %s",
                (pin.employee_id,),
            )
            emp_row = await cur.fetchone()
            if emp_row is None:
                return None
            employee = _row_to_employee(emp_row)
            if employee.status != "active":
                return None

            if pin.one_time:
                await cur.execute(
                    "UPDATE wisp_employee_pins "
                    "SET used_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                    "WHERE pin_id = %s AND used_at IS NULL AND revoked_at IS NULL",
                    (pin.pin_id,),
                )
                if cur.rowcount != 1:
                    return None
                await cur.execute(
                    f"SELECT {_PIN_COLUMNS} FROM wisp_employee_pins WHERE pin_id = %s",
                    (pin.pin_id,),
                )
                updated_row = await cur.fetchone()
                assert updated_row is not None
                pin = _row_to_pin(updated_row)

            return pin, employee

    async def revoke_active_pins_for_employee(self, *, employee_id: str) -> int:
        """吊销指定员工名下所有未撤销、未消耗的 PIN。"""
        async with self.db.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_employee_pins "
                "SET revoked_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6) "
                "WHERE employee_id = %s AND revoked_at IS NULL AND used_at IS NULL",
                (employee_id,),
            )
            return int(cur.rowcount)

    async def list_by_employee(self, *, employee_id: str) -> list[EmployeePinRecord]:
        """按员工查询 PIN 元数据列表（仅摘要，无明文）。"""
        async with self.db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_PIN_COLUMNS} FROM wisp_employee_pins "
                    "WHERE employee_id = %s ORDER BY created_at DESC",
                    (employee_id,),
                )
                rows = await cur.fetchall()
        return [_row_to_pin(row) for row in rows]
