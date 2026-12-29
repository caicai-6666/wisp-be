"""Redis 7 单端唯一活跃会话（后登踢前、7 天滑动续期）、停用即时失效与原子 GETDEL WS 票据。"""

from __future__ import annotations

import hashlib
import json
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from fastapi import Header, Request, WebSocket

from app.infrastructure.redis import RedisResource
from app.model import (
    DEFAULT_THINKING_EFFORT,
    EmployeeRecord,
    ThinkingEffortLevel,
    VALID_THINKING_EFFORTS,
)
from app.repository.employee import EmployeeRepository

from .errors import AuthenticationError, AuthorizationError

WS_APP_SUBPROTOCOL = "wisp.v1"
WS_TICKET_SUBPROTOCOL_PREFIX = "wisp-ticket."

_LUA_CREATE_SESSION = """
local old_hash = redis.call('GET', KEYS[1])
if old_hash and old_hash ~= '' and old_hash ~= ARGV[1] then
    redis.call('DEL', ARGV[4] .. old_hash)
end
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
return old_hash or ''
"""

_LUA_GET_SESSION = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return nil
end
local ok, data = pcall(cjson.decode, raw)
if not ok or type(data) ~= 'table' then
    return nil
end
local emp_id = data['employee_id']
if type(emp_id) ~= 'string' or emp_id == '' then
    return nil
end
if redis.call('GET', ARGV[2] .. emp_id) ~= ARGV[1] then
    return nil
end
return raw
"""

_LUA_TOUCH_SESSION = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, data = pcall(cjson.decode, raw)
if not ok or type(data) ~= 'table' then
    return 0
end
local emp_id = data['employee_id']
if type(emp_id) ~= 'string' or emp_id == '' then
    return 0
end
local active_key = ARGV[3] .. emp_id
if redis.call('GET', active_key) ~= ARGV[1] then
    return 0
end
redis.call('EXPIRE', KEYS[1], ARGV[2])
redis.call('EXPIRE', active_key, ARGV[2])
return 1
"""

_LUA_REVOKE_SESSION = """
local emp_id = ''
local raw = redis.call('GET', KEYS[1])
if raw then
    local ok, data = pcall(cjson.decode, raw)
    if ok and type(data) == 'table' and type(data['employee_id']) == 'string' and data['employee_id'] ~= '' then
        emp_id = data['employee_id']
    end
end
if emp_id == '' and ARGV[3] ~= '' then
    emp_id = ARGV[3]
end
redis.call('DEL', KEYS[1])
if emp_id ~= '' then
    local active_key = ARGV[2] .. emp_id
    if redis.call('GET', active_key) == ARGV[1] then
        redis.call('DEL', active_key)
    end
end
return emp_id
"""


def _sha256_hex(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class RedisSessionStore:
    """Redis 统一会话存储：单端唯一活跃会话（后登踢前），仅保存 SHA-256 摘要键与最小载荷，支持滑动续期。"""

    def __init__(self, redis: RedisResource, *, ttl_seconds: int = 604800) -> None:
        self._redis = redis
        self._ttl_seconds = max(60, int(ttl_seconds))

    @property
    def ttl_seconds(self) -> int:
        return self._ttl_seconds

    def _session_prefix(self) -> str:
        return f"{self._redis.key('session')}:"

    def _active_prefix(self) -> str:
        return f"{self._redis.key('active-session')}:"

    def _key(self, token: str) -> str:
        return self._redis.key("session", _sha256_hex(token))

    def _session_key_for_hash(self, token_hash: str) -> str:
        return self._redis.key("session", token_hash)

    def _active_key(self, employee_id: str) -> str:
        return self._redis.key("active-session", employee_id)

    async def create(
        self,
        *,
        employee_id: str,
        auth_subject: str,
        provider: str,
        ttl_seconds: int | None = None,
    ) -> tuple[str, int, str, str | None]:
        effective_ttl = max(60, int(ttl_seconds)) if ttl_seconds is not None else self._ttl_seconds
        token = secrets.token_urlsafe(32)
        new_hash = _sha256_hex(token)
        payload = {
            "employee_id": employee_id,
            "auth_subject": auth_subject,
            "provider": provider,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        client = self._redis.require_client()
        raw_old_hash = await client.eval(
            _LUA_CREATE_SESSION,
            2,
            self._active_key(employee_id),
            self._session_key_for_hash(new_hash),
            new_hash,
            json.dumps(payload, ensure_ascii=False),
            str(effective_ttl),
            self._session_prefix(),
        )
        old_hash = str(raw_old_hash) if raw_old_hash else None
        return token, effective_ttl, new_hash, old_hash

    async def get(self, token: str) -> dict[str, Any] | None:
        cleaned = token.strip()
        if not cleaned:
            return None
        token_hash = _sha256_hex(cleaned)
        client = self._redis.require_client()
        raw = await client.eval(
            _LUA_GET_SESSION,
            1,
            self._session_key_for_hash(token_hash),
            token_hash,
            self._active_prefix(),
        )
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except ValueError:
            return None
        if not isinstance(data, dict):
            return None
        return data

    async def touch(self, token: str) -> bool:
        cleaned = token.strip()
        if not cleaned:
            return False
        token_hash = _sha256_hex(cleaned)
        client = self._redis.require_client()
        res = await client.eval(
            _LUA_TOUCH_SESSION,
            1,
            self._session_key_for_hash(token_hash),
            token_hash,
            str(self._ttl_seconds),
            self._active_prefix(),
        )
        return bool(res)

    async def revoke(self, token: str, *, employee_id: str | None = None) -> tuple[str | None, str]:
        cleaned = token.strip()
        if not cleaned:
            return None, ""
        target_hash = _sha256_hex(cleaned)
        client = self._redis.require_client()
        raw_emp_id = await client.eval(
            _LUA_REVOKE_SESSION,
            1,
            self._session_key_for_hash(target_hash),
            target_hash,
            self._active_prefix(),
            employee_id or "",
        )
        resolved_emp_id = str(raw_emp_id) if raw_emp_id else None
        return resolved_emp_id, target_hash

    async def get_active_session_hash(self, employee_id: str) -> str | None:
        cleaned = employee_id.strip()
        if not cleaned:
            return None
        client = self._redis.require_client()
        raw = await client.get(self._active_key(cleaned))
        return str(raw) if raw else None

    async def is_active_session_hash(self, *, employee_id: str, session_hash: str) -> bool:
        return bool(session_hash) and (await self.get_active_session_hash(employee_id) == session_hash)


class RedisWebSocketTicketStore:
    """语音 WebSocket 一次性票据存储：仅存 SHA-256 摘要，绑定 session_hash，使用 Redis 原子 GETDEL 消费即焚。"""

    def __init__(self, redis: RedisResource, *, ttl_seconds: int = 30) -> None:
        self._redis = redis
        self._ttl_seconds = max(5, int(ttl_seconds))

    @property
    def ttl_seconds(self) -> int:
        return self._ttl_seconds

    def _key(self, ticket: str) -> str:
        return self._redis.key("ws-ticket", _sha256_hex(ticket))

    async def issue(
        self,
        *,
        employee_id: str,
        auth_subject: str,
        provider: str,
        thinking_effort: ThinkingEffortLevel = DEFAULT_THINKING_EFFORT,
        session_hash: str | None = None,
    ) -> tuple[str, int]:
        if thinking_effort not in VALID_THINKING_EFFORTS:
            raise ValueError(f"非法思考强度档位：{thinking_effort!r}")
        ticket = secrets.token_urlsafe(32)
        payload = {
            "employee_id": employee_id,
            "auth_subject": auth_subject,
            "provider": provider,
            "thinking_effort": thinking_effort,
            "session_hash": session_hash,
        }
        client = self._redis.require_client()
        await client.set(self._key(ticket), json.dumps(payload, ensure_ascii=False), ex=self._ttl_seconds)
        return ticket, self._ttl_seconds

    async def consume(
        self,
        ticket: str,
    ) -> tuple[str, str, str, ThinkingEffortLevel, str | None] | None:
        cleaned = ticket.strip()
        if not cleaned:
            return None
        client = self._redis.require_client()
        raw = await client.getdel(self._key(cleaned))
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except ValueError:
            return None
        if not isinstance(data, dict):
            return None
        employee_id = data.get("employee_id")
        auth_subject = data.get("auth_subject")
        provider = data.get("provider") or "web_pin"
        raw_effort = data.get("thinking_effort")
        effort: ThinkingEffortLevel = (
            raw_effort
            if isinstance(raw_effort, str) and raw_effort in VALID_THINKING_EFFORTS
            else DEFAULT_THINKING_EFFORT
        )  # type: ignore[assignment]
        raw_session_hash = data.get("session_hash")
        session_hash = (
            raw_session_hash.strip()
            if isinstance(raw_session_hash, str) and raw_session_hash.strip()
            else None
        )
        if not isinstance(employee_id, str) or not isinstance(auth_subject, str):
            return None
        return employee_id, auth_subject, str(provider), effort, session_hash


@dataclass(frozen=True)
class AuthenticatedEmployee:
    """经 Redis 会话核实并实时复查 MySQL 在职状态的可信员工上下文。"""

    employee_id: str
    auth_subject: str
    display_name: str
    department: str
    title: str
    wisp_tree_id: str
    voice_dnd: bool
    auth_provider: str = "web_pin"
    session_hash: str | None = field(default=None, repr=False)


def extract_bearer_token(authorization: str | None) -> str:
    """从 Authorization 请求头提取 Bearer 不透明会话令牌。"""
    if not authorization or not authorization.strip():
        raise AuthenticationError("missing_token", "缺少认证令牌。")
    parts = authorization.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AuthenticationError("invalid_authorization_header", "认证头必须使用 Bearer Token 格式。")
    return parts[1].strip()


class AuthService:
    """统一管理 Redis 单端唯一会话签发/滑动续期/吊销、在职复查与 Redis WS 一次性票据。"""

    def __init__(
        self,
        employee_repo: EmployeeRepository,
        *,
        redis: RedisResource,
        session_ttl_seconds: int = 604800,
        ws_ticket_ttl_seconds: int = 30,
    ) -> None:
        self._employee_repo = employee_repo
        self._sessions = RedisSessionStore(redis, ttl_seconds=session_ttl_seconds)
        self._ws_tickets = RedisWebSocketTicketStore(redis, ttl_seconds=ws_ticket_ttl_seconds)

    @property
    def session_ttl_seconds(self) -> int:
        return self._sessions.ttl_seconds

    def to_authenticated(
        self,
        employee: EmployeeRecord,
        *,
        provider: str,
        session_hash: str | None = None,
    ) -> AuthenticatedEmployee:
        return AuthenticatedEmployee(
            employee_id=employee.employee_id,
            auth_subject=employee.auth_subject,
            display_name=employee.display_name,
            department=employee.department,
            title=employee.title,
            wisp_tree_id=employee.wisp_tree_id,
            voice_dnd=employee.voice_dnd,
            auth_provider=provider,
            session_hash=session_hash,
        )

    async def create_session(
        self,
        employee: EmployeeRecord,
        *,
        provider: str,
        ttl_seconds: int | None = None,
    ) -> tuple[str, int, str, str | None]:
        """为已通过认证的在职员工签发 Redis 唯一不透明会话令牌（原子踢除旧会话）。"""
        if employee.status != "active":
            raise AuthorizationError("employee_inactive", "当前员工账号未在职或已停用。")
        return await self._sessions.create(
            employee_id=employee.employee_id,
            auth_subject=employee.auth_subject,
            provider=provider,
            ttl_seconds=ttl_seconds,
        )

    async def get_active_session_hash(self, employee_id: str) -> str | None:
        return await self._sessions.get_active_session_hash(employee_id)

    async def is_session_hash_active(self, *, employee_id: str, session_hash: str) -> bool:
        return await self._sessions.is_active_session_hash(
            employee_id=employee_id,
            session_hash=session_hash,
        )

    async def issue_ws_ticket(
        self,
        employee: AuthenticatedEmployee,
        *,
        thinking_effort: ThinkingEffortLevel = DEFAULT_THINKING_EFFORT,
    ) -> tuple[str, int]:
        """为已通过 HTTP Bearer 鉴权的员工签发 Redis 一次性短时 WS 票据（含 session_hash 与无状态思考强度档位）。"""
        return await self._ws_tickets.issue(
            employee_id=employee.employee_id,
            auth_subject=employee.auth_subject,
            provider=employee.auth_provider,
            thinking_effort=thinking_effort,
            session_hash=employee.session_hash,
        )

    async def _load_active_employee(
        self,
        subject: str,
        *,
        provider: str,
        expected_employee_id: str | None = None,
        session_hash: str | None = None,
    ) -> AuthenticatedEmployee:
        employee = await self._employee_repo.get_by_auth_subject(subject)
        if employee is None:
            raise AuthenticationError("employee_not_registered", "当前身份未绑定有效员工账号。")
        if expected_employee_id is not None and employee.employee_id != expected_employee_id:
            raise AuthenticationError("invalid_token", "会话主体与员工记录不匹配。")
        if employee.status != "active":
            raise AuthorizationError("employee_inactive", "当前员工账号未在职或已停用。")
        return self.to_authenticated(employee, provider=provider, session_hash=session_hash)

    async def authenticate_token(
        self,
        token: str,
        *,
        touch_ttl: bool = True,
    ) -> AuthenticatedEmployee:
        cleaned = token.strip()
        session = await self._sessions.get(cleaned)
        if session is None:
            raise AuthenticationError("invalid_token", "会话无效或已过期，请重新登录。")
        emp_id = session.get("employee_id")
        subject = session.get("auth_subject")
        provider = str(session.get("provider") or "web_pin")
        token_hash = _sha256_hex(cleaned)
        if not isinstance(emp_id, str) or not isinstance(subject, str) or not subject.strip():
            await self._sessions.revoke(
                cleaned,
                employee_id=emp_id if isinstance(emp_id, str) else None,
            )
            raise AuthenticationError("invalid_token", "会话数据异常，请重新登录。")
        try:
            current = await self._load_active_employee(
                subject.strip(),
                provider=provider,
                expected_employee_id=emp_id,
                session_hash=token_hash,
            )
        except (AuthenticationError, AuthorizationError):
            # 停用或已移除账号顺带清理 Redis 会话，确保即时失效。
            await self._sessions.revoke(cleaned, employee_id=emp_id)
            raise
        if touch_ttl:
            if not await self._sessions.touch(cleaned):
                raise AuthenticationError("invalid_token", "会话无效或已过期，请重新登录。")
        return current

    async def authenticate_authorization_header(
        self,
        authorization: str | None,
        *,
        touch_ttl: bool = True,
    ) -> AuthenticatedEmployee:
        token = extract_bearer_token(authorization)
        return await self.authenticate_token(token, touch_ttl=touch_ttl)

    async def revoke_authorization_header(self, authorization: str | None) -> AuthenticatedEmployee:
        """退出登录：校验会话但不续期，随后原子吊销 Redis 会话键（不误删新登录设备的 active-session）。"""
        token = extract_bearer_token(authorization)
        current = await self.authenticate_token(token, touch_ttl=False)
        await self._sessions.revoke(token, employee_id=current.employee_id)
        return current

    async def authenticate_websocket(
        self,
        websocket: WebSocket,
    ) -> tuple[AuthenticatedEmployee, str | None, ThinkingEffortLevel | None]:
        """WebSocket 仅接受 Authorization Bearer 会话令牌或 Sec-WebSocket-Protocol 一次性票据，严禁 URL query 传凭据。"""
        auth_header = websocket.headers.get("authorization")
        if auth_header:
            employee = await self.authenticate_authorization_header(auth_header)
            return employee, None, None

        raw_proto = websocket.headers.get("sec-websocket-protocol") or ""
        if raw_proto.strip():
            offered = [part.strip() for part in raw_proto.split(",") if part.strip()]
            ticket_value: str | None = None
            has_app_proto = WS_APP_SUBPROTOCOL in offered
            for item in offered:
                if item.startswith(WS_TICKET_SUBPROTOCOL_PREFIX):
                    ticket_value = item[len(WS_TICKET_SUBPROTOCOL_PREFIX) :]
                    break
            if ticket_value:
                consumed = await self._ws_tickets.consume(ticket_value)
                if consumed is None:
                    raise AuthenticationError("invalid_ws_ticket", "WebSocket 票据无效、已使用或已过期。")
                expected_emp_id, auth_subject, provider, thinking_effort, ticket_session_hash = consumed
                if not ticket_session_hash or not await self._sessions.is_active_session_hash(
                    employee_id=expected_emp_id,
                    session_hash=ticket_session_hash,
                ):
                    raise AuthenticationError(
                        "ws_ticket_session_inactive",
                        "WebSocket 票据所属会话已失效，请重新登录。",
                    )
                employee = await self._load_active_employee(
                    auth_subject,
                    provider=provider,
                    expected_employee_id=expected_emp_id,
                    session_hash=ticket_session_hash,
                )
                # 服务端仅回显应用协议名 wisp.v1，绝不把票据回显给客户端。
                return employee, (WS_APP_SUBPROTOCOL if has_app_proto else None), thinking_effort

        raise AuthenticationError("missing_token", "缺少有效的 WebSocket 认证头或一次性票据。")


async def get_current_employee(
    request: Request,
    authorization: str | None = Header(default=None),
) -> AuthenticatedEmployee:
    """FastAPI 依赖注入：严禁信任客户端传入的 employee_id 或角色 Header。"""
    auth_service: AuthService = request.app.state.auth_service
    return await auth_service.authenticate_authorization_header(authorization)
