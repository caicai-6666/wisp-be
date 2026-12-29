"""Temporal 客户端延迟连接与非阻塞健康探测封装。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING

from app.config.temporal import TemporalSettings

if TYPE_CHECKING:
    from temporalio.client import Client


class TemporalDisabledError(RuntimeError):
    """TEMPORAL_ENABLED=false 时尝试主动建立连接抛出。"""


@dataclass(frozen=True)
class TemporalHealthStatus:
    """脱敏 Temporal 探测状态对象。"""

    enabled: bool
    ok: bool
    address: str
    namespace: str
    detail: str


async def connect_temporal_client(
    settings: TemporalSettings,
    *,
    timeout_seconds: float = 10.0,
) -> "Client":
    """按配置延迟连接 Temporal 服务（未启用时立即拒绝，不产生任何网络开销）。"""
    if not settings.enabled:
        raise TemporalDisabledError("Temporal 未启用（TEMPORAL_ENABLED=false），已跳过连接。")
    from temporalio.client import Client

    return await asyncio.wait_for(
        Client.connect(settings.address, namespace=settings.namespace),
        timeout=timeout_seconds,
    )


async def ping_temporal(
    settings: TemporalSettings,
    *,
    timeout_seconds: float = 5.0,
) -> TemporalHealthStatus:
    """非阻塞健康探测：未启用时零网络调用直接返回 enabled=False, ok=True。"""
    if not settings.enabled:
        return TemporalHealthStatus(
            enabled=False,
            ok=True,
            address=settings.address,
            namespace=settings.namespace,
            detail="disabled",
        )
    try:
        client = await connect_temporal_client(settings, timeout_seconds=timeout_seconds)
        serving = await asyncio.wait_for(client.service_client.check_health(), timeout=timeout_seconds)
        return TemporalHealthStatus(
            enabled=True,
            ok=bool(serving),
            address=settings.address,
            namespace=settings.namespace,
            detail="serving" if serving else "not_serving",
        )
    except Exception as exc:
        return TemporalHealthStatus(
            enabled=True,
            ok=False,
            address=settings.address,
            namespace=settings.namespace,
            detail=type(exc).__name__,
        )
