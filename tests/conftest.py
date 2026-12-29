"""隔离测试夹具：在 wisp-mysql-dev 上创建独立临时测试库，结束后精准清理授权、库与 tests/tmp/pytest。"""

from __future__ import annotations

import re
import shutil
import uuid
from collections.abc import AsyncIterator
from typing import Any

import asyncmy
import pytest_asyncio
from agent_core import schema_sql

from app.config import PROJECT_ROOT, load_raw_env
from app.config.database import MySQLSettings
from app.config.redis import RedisSettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource


def _load_wisp_ddl_statements() -> list[str]:
    schema_md = PROJECT_ROOT / "description" / "architecture" / "data" / "wisp-mysql-schema.md"
    text = schema_md.read_text(encoding="utf-8")
    blocks = re.findall(r"```sql\n(.*?)```", text, re.S)
    assert len(blocks) == 11, f"预期 11 个建表 DDL，实际 {len(blocks)}"
    return [b.strip().rstrip(";") for b in blocks]


def _split_sql_statements(script: str) -> list[str]:
    return [stmt.strip() for stmt in script.split(";") if stmt.strip()]


def pytest_unconfigure(config: Any) -> None:
    """自动清理本次测试产生的 tests/tmp/pytest，保留 tests/tmp/.gitkeep。"""
    _ = config
    pytest_tmp = PROJECT_ROOT / "tests" / "tmp" / "pytest"
    if pytest_tmp.exists():
        shutil.rmtree(pytest_tmp, ignore_errors=True)


@pytest_asyncio.fixture
async def isolated_mysql() -> AsyncIterator[MySQLResource]:
    """为每个测试创建独立 wisp_test_<hex> 临时库，仅清理本次成功创建的授权与库，不动既有记录。"""
    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    app_user = raw.get("MYSQL_USER") or "wisp"
    app_password = raw.get("MYSQL_PASSWORD") or ""
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert app_password and root_password, "本机 .env 缺少 MYSQL_PASSWORD 或 MYSQL_ROOT_PASSWORD"

    temp_db = f"wisp_test_{uuid.uuid4().hex[:12]}"
    admin_conn = await asyncmy.connect(
        host=host,
        port=port,
        user="root",
        password=root_password,
        connect_timeout=5,
        autocommit=True,
    )
    resource: MySQLResource | None = None
    db_created = False
    grant_created = False
    try:
        async with admin_conn.cursor() as cur:
            await cur.execute(
                f"CREATE DATABASE `{temp_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
            )
            db_created = True
            await cur.execute(f"GRANT ALL PRIVILEGES ON `{temp_db}`.* TO %s@'%%'", (app_user,))
            grant_created = True
            await cur.execute(f"USE `{temp_db}`")
            for stmt in _split_sql_statements(schema_sql("mysql")):
                await cur.execute(stmt)
            for stmt in _load_wisp_ddl_statements():
                await cur.execute(stmt)

        settings = MySQLSettings(
            host=host,
            port=port,
            database=temp_db,
            user=app_user,
            password=app_password,
            connect_timeout_seconds=5,
            operation_timeout_seconds=10,
        )
        resource = MySQLResource(settings)
        # 预热 6 连接以覆盖并发抢占与跨员工/同员工小纸条死锁回归测试。
        await resource.start(minsize=6, maxsize=8)
        yield resource
    finally:
        if resource is not None:
            await resource.close()
        async with admin_conn.cursor() as cur:
            if grant_created:
                await cur.execute(f"REVOKE ALL PRIVILEGES ON `{temp_db}`.* FROM %s@'%%'", (app_user,))
            if db_created:
                await cur.execute(f"DROP DATABASE IF EXISTS `{temp_db}`")
        admin_conn.close()


@pytest_asyncio.fixture
async def isolated_redis() -> AsyncIterator[RedisResource]:
    """使用唯一 wisp_test_<hex> 键前缀隔离测试，结束后精准扫描删除该前缀全部键。"""
    raw = load_raw_env()
    host = raw.get("REDIS_HOST") or "127.0.0.1"
    port = int(raw.get("REDIS_PORT") or 10379)
    db = int(raw.get("REDIS_DB") or 0)
    password = raw.get("REDIS_PASSWORD") or ""
    assert password, "本机 .env 缺少 REDIS_PASSWORD"

    prefix = f"wisp_test_{uuid.uuid4().hex[:12]}"
    settings = RedisSettings(
        host=host,
        port=port,
        db=db,
        password=password,
        key_prefix=prefix,
        connect_timeout_seconds=5,
        socket_timeout_seconds=5,
    )
    resource = RedisResource(settings)
    await resource.start()
    try:
        yield resource
    finally:
        client = resource.client
        if client is not None:
            batch: list[str] = []
            async for key in client.scan_iter(match=f"{prefix}:*", count=200):
                batch.append(key)
                if len(batch) >= 200:
                    await client.delete(*batch)
                    batch.clear()
            if batch:
                await client.delete(*batch)
        await resource.close()
