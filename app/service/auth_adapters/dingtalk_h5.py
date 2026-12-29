"""钉钉 H5 预留认证适配器（兼容 auth_code 与 access_token 载荷契约，未接入线上 SDK）。"""

from __future__ import annotations

from typing import Any

from pydantic import SecretStr

from app.service.errors import ServiceUnavailableError

from .base import AuthLoginResult, AuthProviderPublicInfo


class DingTalkH5AuthAdapter:
    """预留标准钉钉 H5 免登适配器位；未配置或未实现线上校验时统一返回 503。"""

    def __init__(
        self,
        *,
        enabled: bool = False,
        corp_id: str = "",
        app_key: str = "",
        app_secret: SecretStr = SecretStr(""),
    ) -> None:
        self._enabled = bool(enabled)
        self._corp_id = corp_id.strip()
        self._app_key = app_key.strip()
        self._app_secret = app_secret

    @property
    def name(self) -> str:
        return "dingtalk_h5"

    def is_configured(self) -> bool:
        return bool(
            self._enabled
            and self._corp_id
            and self._app_key
            and self._app_secret.get_secret_value()
        )

    def public_info(self) -> AuthProviderPublicInfo:
        public: dict[str, Any] = {
            "supported_fields": ["auth_code", "access_token"],
        }
        if self._corp_id:
            public["corp_id"] = self._corp_id
        return AuthProviderPublicInfo(
            provider=self.name,
            display_name="钉钉免登",
            configured=self.is_configured(),
            public_config=public,
        )

    async def authenticate(
        self,
        payload: dict[str, Any],
        *,
        client_ip: str,
    ) -> AuthLoginResult:
        _ = (payload, client_ip)
        raise ServiceUnavailableError(
            "auth_provider_not_configured",
            "钉钉认证尚未启用或未接入线上 SDK。",
        )
