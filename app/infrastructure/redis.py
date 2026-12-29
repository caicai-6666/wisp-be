"""Redis 7 异步连接池与键命名空间封装。"""

from __future__ import annotations

import redis.asyncio as aioredis

from app.config.redis import RedisSettings


class RedisResource:
    """统一管理 redis.asyncio 客户端生命周期、健康探活与前缀命名空间。"""

    def __init__(self, settings: RedisSettings) -> None:
        self.settings = settings
        self.client: aioredis.Redis | None = None

    async def start(self) -> aioredis.Redis:
        """建立异步连接池并执行 PING 核验连通性与密码认证。"""
        if self.client is not None:
            return self.client
        password = self.settings.password.get_secret_value() or None
        client = aioredis.Redis(
            host=self.settings.host,
            port=self.settings.port,
            db=self.settings.db,
            password=password,
            socket_connect_timeout=self.settings.connect_timeout_seconds,
            socket_timeout=self.settings.socket_timeout_seconds,
            decode_responses=True,
            health_check_interval=30,
        )
        try:
            await client.ping()
        except BaseException:
            await client.aclose()
            raise
        self.client = client
        return client

    def require_client(self) -> aioredis.Redis:
        """确保 Redis 客户端已初始化，避免静默使用空句柄。"""
        if self.client is None:
            raise RuntimeError("Redis 客户端尚未初始化，请先调用 start()。")
        return self.client

    def key(self, *parts: str) -> str:
        """按配置前缀拼接规范键名，例如 wisp:session:<sha256>。"""
        cleaned = [p.strip().strip(":") for p in parts if p and p.strip().strip(":")]
        if not cleaned:
            raise ValueError("Redis 键名分段不能为空。")
        return ":".join((self.settings.key_prefix, *cleaned))

    async def ping(self) -> bool:
        client = self.require_client()
        return bool(await client.ping())

    async def close(self) -> None:
        """安全关闭异步连接池。"""
        client = self.client
        self.client = None
        if client is not None:
            await client.aclose()
