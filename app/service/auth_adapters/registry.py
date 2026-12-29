"""可插拔认证适配器注册表。"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from app.service.errors import BusinessPolicyError, ServiceUnavailableError

from .base import AuthLoginResult, AuthProviderAdapter, AuthProviderPublicInfo


class AuthProviderRegistry:
    """统一管理认证适配器注册、公开元信息枚举与登录分发。"""

    def __init__(
        self,
        *,
        adapters: Iterable[AuthProviderAdapter] = (),
        enabled_providers: Iterable[str] = ("web_pin",),
    ) -> None:
        self._adapters: dict[str, AuthProviderAdapter] = {}
        for adapter in adapters:
            self.register(adapter)
        self._enabled = frozenset(p.strip().lower() for p in enabled_providers if p and p.strip())

    def register(self, adapter: AuthProviderAdapter) -> None:
        self._adapters[adapter.name.strip().lower()] = adapter

    def list_enabled_public_info(self) -> list[AuthProviderPublicInfo]:
        """仅返回已列入启用列表且完成必要配置的公开认证方式信息。"""
        items: list[AuthProviderPublicInfo] = []
        for name, adapter in self._adapters.items():
            if name in self._enabled and adapter.is_configured():
                items.append(adapter.public_info())
        return items

    async def authenticate(
        self,
        provider: str,
        payload: dict[str, Any],
        *,
        client_ip: str,
    ) -> AuthLoginResult:
        key = (provider or "").strip().lower()
        adapter = self._adapters.get(key)
        if adapter is None:
            raise BusinessPolicyError(
                "unsupported_auth_provider",
                "不支持的认证方式。",
            )
        if key not in self._enabled or not adapter.is_configured():
            raise ServiceUnavailableError(
                "auth_provider_not_configured",
                "该认证方式尚未启用或未配置完整凭据。",
            )
        return await adapter.authenticate(payload, client_ip=client_ip)
