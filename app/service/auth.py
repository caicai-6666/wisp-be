"""基于 HS256 签名 Bearer Token 的服务端可信身份认证、审批白名单与单次 WS 票据。"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from dataclasses import dataclass

from fastapi import Header, Request, WebSocket
from pydantic import SecretStr

from app.repository.employee import EmployeeRepository

from .errors import AuthenticationError, AuthorizationError

_JWT_HEADER = {"alg": "HS256", "typ": "JWT"}
WS_APP_SUBPROTOCOL = "wisp.v1"
WS_TICKET_SUBPROTOCOL_PREFIX = "wisp-ticket."


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode((segment + padding).encode("ascii"))


def issue_access_token(
    *,
    auth_subject: str,
    secret_key: str,
    expire_minutes: int = 60,
    now_ts: int | None = None,
) -> str:
    """签发标准 HS256 Bearer Token（仅使用 Python 标准库，无额外依赖）。"""
    if not secret_key:
        raise ValueError("AUTH_SECRET_KEY 未配置，无法签发访问令牌。")
    subject = auth_subject.strip()
    if not subject:
        raise ValueError("auth_subject 不能为空。")
    if expire_minutes <= 0:
        raise ValueError("expire_minutes 必须为正整数。")
    issued_at = int(time.time()) if now_ts is None else int(now_ts)
    payload = {
        "sub": subject,
        "iat": issued_at,
        "exp": issued_at + int(expire_minutes) * 60,
    }
    header_b64 = _b64url_encode(json.dumps(_JWT_HEADER, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    signature = hmac.new(secret_key.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(signature)}"


def verify_access_token(
    *,
    token: str,
    secret_key: str,
    now_ts: int | None = None,
) -> str:
    """恒定时间校验 HS256 JWT，成功返回可信 auth_subject（sub）。"""
    if not secret_key:
        raise AuthenticationError("auth_not_configured", "服务认证密钥尚未配置。")
    parts = token.strip().split(".")
    if len(parts) != 3 or any(not p for p in parts):
        raise AuthenticationError("invalid_token", "访问令牌格式不合法。")
    header_b64, payload_b64, signature_b64 = parts
    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
        provided_sig = _b64url_decode(signature_b64)
    except Exception:
        raise AuthenticationError("invalid_token", "访问令牌解析失败。") from None

    if not isinstance(header, dict) or header.get("alg") != "HS256":
        raise AuthenticationError("invalid_token", "不支持的令牌签名算法。")
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(secret_key.encode("utf-8"), signing_input, hashlib.sha256).digest()
    if not hmac.compare_digest(provided_sig, expected_sig):
        raise AuthenticationError("invalid_token", "访问令牌签名校验失败。")

    if not isinstance(payload, dict):
        raise AuthenticationError("invalid_token", "访问令牌载荷不合法。")
    exp = payload.get("exp")
    if type(exp) is not int:
        raise AuthenticationError("invalid_token", "访问令牌缺少有效过期时间。")
    current_ts = int(time.time()) if now_ts is None else int(now_ts)
    if exp <= current_ts:
        raise AuthenticationError("token_expired", "访问令牌已过期，请重新认证。")
    sub = payload.get("sub")
    if not isinstance(sub, str) or not sub.strip():
        raise AuthenticationError("invalid_token", "访问令牌缺少主体标识。")
    return sub.strip()


class WebSocketTicketStore:
    """浏览器安全 WebSocket 一次性短时票据库（仅存 SHA-256 摘要，消费即焚，避免 URL query 暴露长期 JWT）。"""

    def __init__(self, *, ttl_seconds: int = 30, max_entries: int = 1000) -> None:
        self._ttl_seconds = max(5, int(ttl_seconds))
        self._max_entries = max(10, int(max_entries))
        self._entries: dict[str, tuple[str, str, float]] = {}

    @property
    def ttl_seconds(self) -> int:
        return self._ttl_seconds

    def _prune(self, now: float) -> None:
        expired = [k for k, (_, _, exp) in self._entries.items() if exp <= now]
        for key in expired:
            self._entries.pop(key, None)

    def issue(self, *, employee_id: str, auth_subject: str) -> tuple[str, int]:
        now = time.monotonic()
        self._prune(now)
        if len(self._entries) >= self._max_entries:
            oldest_key = min(self._entries, key=lambda k: self._entries[k][2])
            self._entries.pop(oldest_key, None)
        ticket = secrets.token_urlsafe(32)
        digest = hashlib.sha256(ticket.encode("utf-8")).hexdigest()
        self._entries[digest] = (employee_id, auth_subject, now + self._ttl_seconds)
        return ticket, self._ttl_seconds

    def consume(self, ticket: str) -> tuple[str, str] | None:
        cleaned = ticket.strip()
        if not cleaned:
            return None
        digest = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()
        record = self._entries.pop(digest, None)
        if record is None:
            return None
        employee_id, auth_subject, expires_at = record
        if expires_at <= time.monotonic():
            return None
        return employee_id, auth_subject


@dataclass(frozen=True)
class AuthenticatedEmployee:
    """经服务端验签并查库核实的在职员工可信上下文。"""

    employee_id: str
    auth_subject: str
    display_name: str
    department: str
    title: str
    wisp_tree_id: str
    voice_dnd: bool
    is_approver: bool


class AuthService:
    """统一管理 HS256 验签、auth_subject 映射、服务端审批白名单与 WS 一次性票据。"""

    def __init__(
        self,
        employee_repo: EmployeeRepository,
        *,
        secret_key: SecretStr,
        expire_minutes: int = 60,
        approver_auth_subjects: tuple[str, ...] = (),
        ws_ticket_ttl_seconds: int = 30,
    ) -> None:
        self._employee_repo = employee_repo
        self._secret_key = secret_key
        self._expire_minutes = expire_minutes
        self._approver_subjects = frozenset(s.strip() for s in approver_auth_subjects if s.strip())
        self._ws_tickets = WebSocketTicketStore(ttl_seconds=ws_ticket_ttl_seconds)

    def issue_token(self, auth_subject: str, *, now_ts: int | None = None) -> str:
        """供受控认证流程或离线测试签发访问令牌。"""
        return issue_access_token(
            auth_subject=auth_subject,
            secret_key=self._secret_key.get_secret_value(),
            expire_minutes=self._expire_minutes,
            now_ts=now_ts,
        )

    def issue_ws_ticket(self, employee: AuthenticatedEmployee) -> tuple[str, int]:
        """为已通过 HTTP Bearer 鉴权的员工签发一次性短时 WS 票据。"""
        return self._ws_tickets.issue(
            employee_id=employee.employee_id,
            auth_subject=employee.auth_subject,
        )

    async def _load_active_employee(self, subject: str) -> AuthenticatedEmployee:
        employee = await self._employee_repo.get_by_auth_subject(subject)
        if employee is None:
            raise AuthenticationError("employee_not_registered", "当前身份未绑定有效员工账号。")
        if employee.status != "active":
            raise AuthorizationError("employee_inactive", "当前员工账号未在职或已停用。")
        return AuthenticatedEmployee(
            employee_id=employee.employee_id,
            auth_subject=employee.auth_subject,
            display_name=employee.display_name,
            department=employee.department,
            title=employee.title,
            wisp_tree_id=employee.wisp_tree_id,
            voice_dnd=employee.voice_dnd,
            is_approver=employee.auth_subject in self._approver_subjects,
        )

    async def authenticate_token(self, token: str) -> AuthenticatedEmployee:
        subject = verify_access_token(
            token=token,
            secret_key=self._secret_key.get_secret_value(),
        )
        return await self._load_active_employee(subject)

    async def authenticate_authorization_header(self, authorization: str | None) -> AuthenticatedEmployee:
        if not authorization or not authorization.strip():
            raise AuthenticationError("missing_token", "缺少认证令牌。")
        parts = authorization.strip().split(" ", 1)
        if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
            raise AuthenticationError("invalid_authorization_header", "认证头必须使用 Bearer Token 格式。")
        return await self.authenticate_token(parts[1].strip())

    async def authenticate_websocket(self, websocket: WebSocket) -> tuple[AuthenticatedEmployee, str | None]:
        """WebSocket 仅接受 Authorization Bearer 头或 Sec-WebSocket-Protocol 一次性票据，严禁 URL query 传长期凭据。"""
        auth_header = websocket.headers.get("authorization")
        if auth_header:
            employee = await self.authenticate_authorization_header(auth_header)
            return employee, None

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
                consumed = self._ws_tickets.consume(ticket_value)
                if consumed is None:
                    raise AuthenticationError("invalid_ws_ticket", "WebSocket 票据无效、已使用或已过期。")
                expected_emp_id, auth_subject = consumed
                employee = await self._load_active_employee(auth_subject)
                if employee.employee_id != expected_emp_id:
                    raise AuthenticationError("invalid_ws_ticket", "WebSocket 票据主体不匹配。")
                # 服务端仅回显应用协议名 wisp.v1，绝不把票据回显给客户端。
                return employee, (WS_APP_SUBPROTOCOL if has_app_proto else None)

        raise AuthenticationError("missing_token", "缺少有效的 WebSocket 认证头或一次性票据。")


async def get_current_employee(
    request: Request,
    authorization: str | None = Header(default=None),
) -> AuthenticatedEmployee:
    """FastAPI 依赖注入：严禁信任客户端传入的 employee_id 或角色 Header。"""
    auth_service: AuthService = request.app.state.auth_service
    return await auth_service.authenticate_authorization_header(authorization)
