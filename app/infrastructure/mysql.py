"""MySQL 8.4 异步连接池与 agent-core MySQLStorage 同库校验封装。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncmy
from agent_core import MySQLStorage

from app.config.database import MySQLSettings


class MySQLResource:
    """统一管理 asyncmy 连接池、UTC 会话时区与 agent-core 框架表校验。"""

    def __init__(self, settings: MySQLSettings) -> None:
        self.settings = settings
        self.pool: asyncmy.Pool | None = None
        self.storage: MySQLStorage | None = None

    async def start(self, *, minsize: int = 1, maxsize: int = 10) -> MySQLStorage:
        """建立连接池，强制会话 UTC 时区，并完成 MySQLStorage.connect 校验。"""
        if self.pool is not None and self.storage is not None:
            return self.storage
        pool = await asyncmy.create_pool(
            host=self.settings.host,
            port=self.settings.port,
            user=self.settings.user,
            password=self.settings.password.get_secret_value(),
            db=self.settings.database,
            minsize=minsize,
            maxsize=maxsize,
            connect_timeout=self.settings.connect_timeout_seconds,
            charset="utf8mb4",
            autocommit=False,
            init_command="SET time_zone = '+00:00'",
        )
        try:
            storage = await MySQLStorage.connect(pool)
        except BaseException:
            pool.close()
            await pool.wait_closed()
            raise
        self.pool = pool
        self.storage = storage
        return storage

    def require_pool(self) -> asyncmy.Pool:
        """确保连接池已初始化，避免静默使用空句柄。"""
        if self.pool is None:
            raise RuntimeError("MySQL 连接池尚未初始化，请先调用 start()。")
        return self.pool

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        """借用只读连接；结束后回滚未提交事务并归还连接池。"""
        pool = self.require_pool()
        async with pool.acquire() as conn:
            try:
                yield conn
            finally:
                await conn.rollback()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Any]:
        """提供显式 InnoDB 事务游标上下文，异常时自动回滚。"""
        pool = self.require_pool()
        async with pool.acquire() as conn:
            await conn.begin()
            try:
                async with conn.cursor() as cur:
                    yield cur
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise

    async def close(self) -> None:
        """关闭连接池并清理引用。"""
        pool = self.pool
        self.pool = None
        self.storage = None
        if pool is not None:
            pool.close()
            await pool.wait_closed()
