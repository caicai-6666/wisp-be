"""统一可插拔认证路由：枚举公开方式、可信代理 IP 解析、登录签发 7 天滑动会话与退出吊销。"""

from __future__ import annotations

import ipaddress

from fastapi import APIRouter, Header, Request

from app.schema import (
    AuthLoginRequest,
    AuthLoginResponse,
    AuthLogoutResponse,
    AuthProviderItemResponse,
    AuthProvidersResponse,
    EmployeeProfileResponse,
)
from app.service.auth import AuthService, AuthenticatedEmployee
from app.service.auth_adapters import AuthProviderRegistry

router = APIRouter(prefix="/auth", tags=["auth"])


def resolve_client_ip(request: Request, trusted_proxy_cidrs: tuple[str, ...]) -> str:
    """仅在直连对端命中可信代理白名单时，从右向左解析 X-Forwarded-For；默认不信任任意转发头。"""
    peer = request.client.host if request.client and request.client.host else "unknown"
    if not trusted_proxy_cidrs:
        return peer
    try:
        peer_ip = ipaddress.ip_address(peer)
        networks = tuple(ipaddress.ip_network(item, strict=False) for item in trusted_proxy_cidrs)
    except ValueError:
        return peer
    if not any(peer_ip in net for net in networks):
        return peer

    xff = request.headers.get("x-forwarded-for")
    if xff:
        for part in reversed(xff.split(",")):
            candidate = part.strip()
            if not candidate:
                continue
            try:
                cand_ip = ipaddress.ip_address(candidate)
            except ValueError:
                return peer
            if not any(cand_ip in net for net in networks):
                return str(cand_ip)

    real_ip_raw = (request.headers.get("x-real-ip") or "").strip()
    if real_ip_raw:
        try:
            real_ip = ipaddress.ip_address(real_ip_raw)
        except ValueError:
            return peer
        if not any(real_ip in net for net in networks):
            return str(real_ip)

    return peer


def to_employee_profile(current: AuthenticatedEmployee) -> EmployeeProfileResponse:
    return EmployeeProfileResponse(
        employee_id=current.employee_id,
        display_name=current.display_name,
        department=current.department,
        title=current.title,
        voice_dnd=current.voice_dnd,
        auth_provider=current.auth_provider,
    )


@router.get("/providers", response_model=AuthProvidersResponse)
async def list_auth_providers(request: Request) -> AuthProvidersResponse:
    """返回当前启用且已配置的认证方式及浏览器公开非敏感字段。"""
    registry: AuthProviderRegistry = request.app.state.auth_provider_registry
    items = [
        AuthProviderItemResponse(
            provider=info.provider,
            display_name=info.display_name,
            configured=info.configured,
            public_config=info.public_config,
        )
        for info in registry.list_enabled_public_info()
    ]
    return AuthProvidersResponse(providers=items)


@router.post("/login", response_model=AuthLoginResponse)
async def login(request: Request, body: AuthLoginRequest) -> AuthLoginResponse:
    """按 provider 分发认证适配器，通过后签发 Redis 7 天滑动续期不透明会话令牌。"""
    registry: AuthProviderRegistry = request.app.state.auth_provider_registry
    auth_service: AuthService = request.app.state.auth_service
    trusted_cidrs: tuple[str, ...] = request.app.state.settings.auth.trusted_proxy_cidrs
    client_ip = resolve_client_ip(request, trusted_cidrs)

    result = await registry.authenticate(
        body.provider,
        body.payload,
        client_ip=client_ip,
    )
    token, expires_in, new_hash, old_hash = await auth_service.create_session(
        result.employee,
        provider=result.provider,
    )
    emp_id = result.employee.employee_id
    if client_event_hub := getattr(request.app.state, "client_event_hub", None):
        before_seq = client_event_hub.current_subscriber_seq(emp_id)
        fresh_active = await auth_service.get_active_session_hash(emp_id)
        if fresh_active == new_hash:
            client_event_hub.evict_sessions(
                emp_id,
                exclude_session_hash=new_hash,
                max_subscriber_seq=before_seq,
                reason="session_replaced",
            )
        else:
            for stale_hash in {h for h in (old_hash, new_hash) if h and h != fresh_active}:
                client_event_hub.evict_sessions(
                    emp_id,
                    only_session_hash=stale_hash,
                    max_subscriber_seq=before_seq,
                    reason="session_replaced",
                )
    if voice_registry := getattr(request.app.state, "voice_registry", None):
        await voice_registry.evict_non_active(
            emp_id,
            expected_active_hash=new_hash,
            stale_hashes=tuple(h for h in (old_hash, new_hash) if h),
            get_active_hash=lambda: auth_service.get_active_session_hash(emp_id),
            code=4409,
            reason="session_replaced",
        )
    current = auth_service.to_authenticated(result.employee, provider=result.provider)
    return AuthLoginResponse(
        token=token,
        expires_in_seconds=expires_in,
        provider=result.provider,
        employee=to_employee_profile(current),
    )


@router.post("/logout", response_model=AuthLogoutResponse)
async def logout(
    request: Request,
    authorization: str | None = Header(default=None),
) -> AuthLogoutResponse:
    """立即删除 Redis 对应会话键，并仅断开该会话对应的长连接（不误伤新登录设备）。"""
    auth_service: AuthService = request.app.state.auth_service
    current = await auth_service.revoke_authorization_header(authorization)
    if current.session_hash:
        if client_event_hub := getattr(request.app.state, "client_event_hub", None):
            client_event_hub.evict_sessions(
                current.employee_id,
                only_session_hash=current.session_hash,
                reason="logged_out",
            )
        if voice_registry := getattr(request.app.state, "voice_registry", None):
            await voice_registry.evict(
                current.employee_id,
                code=4401,
                reason="logged_out",
                only_session_hash=current.session_hash,
            )
    return AuthLogoutResponse(logged_out=True)
