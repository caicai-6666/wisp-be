"""可插拔认证适配器协议、公开元信息与统一登录结果对象。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

from app.model import EmployeeRecord


@dataclass(frozen=True)
class AuthProviderPublicInfo:
    """面向浏览器 GET /auth/providers 的公开非敏感元信息（严禁包含任何 Secret）。"""

    provider: str
    display_name: str
    configured: bool
    public_config: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class AuthLoginResult:
    """认证适配器验证成功后的内部结果（供服务层签发 Redis 会话）。"""

    provider: str
    employee: EmployeeRecord


class AuthProviderAdapter(Protocol):
    """标准认证适配器协议。"""

    @property
    def name(self) -> str:
        ...

    def is_configured(self) -> bool:
        ...

    def public_info(self) -> AuthProviderPublicInfo:
        ...

    async def authenticate(
        self,
        payload: dict[str, Any],
        *,
        client_ip: str,
    ) -> AuthLoginResult:
        ...
