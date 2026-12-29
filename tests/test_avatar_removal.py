"""T-040 负向回归测试：用户头像 4 接口下线、OpenAPI/名片/配置零残留、006->007->008×2 与空卷 002 逐字一致。"""

from __future__ import annotations

import uuid
from pathlib import Path

import asyncmy
import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from app.config import PROJECT_ROOT, Settings, load_raw_env
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.voice import VoiceSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.employee import EmployeeRepository
from app.repository.employee_pin import EmployeePinRepository, compute_pin_hash
from tests.fakes import FakeChatProvider, FakeHyMemoryClient, make_fake_hy_memory_factory

_API = "/artisan-engine/wisp/api"
_SECRET = "t040-avatar-removal-secret-key-32"
_EXPECTED_PROFILE_KEYS = {
    "employee_id",
    "display_name",
    "department",
    "title",
    "voice_dnd",
    "auth_provider",
}


def _make_settings(mysql: MySQLResource, redis: RedisResource, tmp_path: Path) -> Settings:
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
        redis=redis.settings,
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(
            storage_dir=tmp_path / "hm",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        ),
        llm=LLMSettings(),
        voice=VoiceSettings(enabled=False),
    )


def _split_sql(sql_text: str) -> list[str]:
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


@pytest.mark.asyncio
async def test_avatar_endpoints_removed_and_profile_has_no_avatar_fields(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 4 个头像接口 404、OpenAPI/名片/配置/仓储零头像残留且不影响登录与免打扰。"""
    assert not hasattr(WispPolicySettings(), "avatar_max_upload_bytes")
    with pytest.raises(ValidationError):
        WispPolicySettings(avatar_max_upload_bytes=1024)  # type: ignore[call-arg]
    assert not hasattr(EmployeeRepository, "update_avatar")
    assert not hasattr(EmployeeRepository, "clear_avatar")

    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    async with app.router.lifespan_context(app):
        emp_repo: EmployeeRepository = app.state.employee_repo
        pin_repo: EmployeePinRepository = app.state.employee_pin_repo

        assert not hasattr(app.state, "avatar_service")
        alice = await emp_repo.create(
            employee_id="emp-t40-a",
            display_name="去头像甲",
            auth_subject="sub-t40a",
            wisp_tree_id="tree-t40a",
            department="产品部",
            title="经理",
        )
        await pin_repo.create_pin(
            employee_id=alice.employee_id,
            pin_hash=compute_pin_hash(secret_key=_SECRET, pin="004040"),
        )

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            login_resp = await client.post(
                f"{_API}/auth/login",
                json={"provider": "web_pin", "payload": {"pin": "004040"}},
            )
            assert login_resp.status_code == 200
            login_body = login_resp.json()
            assert set(login_body["employee"].keys()) == _EXPECTED_PROFILE_KEYS
            assert "avatar_url" not in login_body["employee"]
            assert "avatar_updated_at" not in login_body["employee"]

            headers = {"Authorization": f"Bearer {login_body['token']}"}

            me_resp = await client.get(f"{_API}/me", headers=headers)
            assert me_resp.status_code == 200
            assert set(me_resp.json().keys()) == _EXPECTED_PROFILE_KEYS

            dnd_resp = await client.patch(
                f"{_API}/me/voice-dnd", json={"voice_dnd": True}, headers=headers
            )
            assert dnd_resp.status_code == 200
            assert set(dnd_resp.json().keys()) == _EXPECTED_PROFILE_KEYS
            assert dnd_resp.json()["voice_dnd"] is True

            # 4 个用户头像接口一律返回 404。
            assert (
                await client.put(
                    f"{_API}/me/avatar",
                    headers=headers,
                    files={"file": ("a.png", b"\x89PNG\r\n\x1a\n", "image/png")},
                )
            ).status_code == 404
            assert (await client.get(f"{_API}/me/avatar", headers=headers)).status_code == 404
            assert (await client.delete(f"{_API}/me/avatar", headers=headers)).status_code == 404
            assert (
                await client.get(f"{_API}/employees/{alice.employee_id}/avatar", headers=headers)
            ).status_code == 404

            # OpenAPI 中零 /avatar 路径，且 EmployeeProfileResponse 不含头像字段。
            openapi = (await client.get("/openapi.json")).json()
            avatar_paths = [p for p in openapi.get("paths", {}) if "/avatar" in p]
            assert avatar_paths == []
            profile_props = (
                openapi.get("components", {})
                .get("schemas", {})
                .get("EmployeeProfileResponse", {})
                .get("properties", {})
            )
            assert set(profile_props.keys()) == _EXPECTED_PROFILE_KEYS


@pytest.mark.asyncio
async def test_migration_006_007_008_idempotent_matches_fresh_002_wisp_employees() -> None:
    """验证 006 -> 007 -> 008（连跑两次）与从零建表 002-wisp-schema.sql 的 wisp_employees 逐字一致。"""
    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password

    mysql_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql"
    sql_001 = _split_sql((mysql_dir / "init" / "001-agent-core-schema.sql").read_text(encoding="utf-8"))
    sql_002 = _split_sql((mysql_dir / "init" / "002-wisp-schema.sql").read_text(encoding="utf-8"))
    mig_006 = _split_sql((mysql_dir / "migrations" / "006-employee-avatars.sql").read_text(encoding="utf-8"))
    mig_007 = _split_sql((mysql_dir / "migrations" / "007-guidance-box.sql").read_text(encoding="utf-8"))
    mig_008 = _split_sql((mysql_dir / "migrations" / "008-drop-employee-avatars.sql").read_text(encoding="utf-8"))

    suffix = uuid.uuid4().hex[:8]
    db_fresh = f"wisp_test_m008_fresh_{suffix}"
    db_mig = f"wisp_test_m008_mig_{suffix}"
    created: list[str] = []

    conn = await asyncmy.connect(
        host=host,
        port=port,
        user="root",
        password=root_password,
        connect_timeout=5,
        autocommit=True,
    )
    try:
        async with conn.cursor() as cur:
            for db_name in (db_fresh, db_mig):
                await cur.execute(
                    f"CREATE DATABASE `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
                )
                created.append(db_name)

            await cur.execute(f"USE `{db_fresh}`")
            for stmt in sql_001:
                await cur.execute(stmt)
            for stmt in sql_002:
                await cur.execute(stmt)

            await cur.execute(f"USE `{db_mig}`")
            for stmt in sql_001:
                await cur.execute(stmt)
            for stmt in sql_002:
                await cur.execute(stmt)

            # 006 补回 3 列
            for stmt in mig_006:
                await cur.execute(stmt)
            await cur.execute("SHOW COLUMNS FROM wisp_employees")
            cols_after_006 = {r[0] for r in await cur.fetchall()}
            assert {"avatar_storage_uri", "avatar_mime_type", "avatar_updated_at"} <= cols_after_006

            # 007 保持通过
            for stmt in mig_007:
                await cur.execute(stmt)

            # 008 连跑两次严格幂等
            for _run in range(2):
                for stmt in mig_008:
                    await cur.execute(stmt)

            await cur.execute("SHOW COLUMNS FROM wisp_employees")
            cols_after_008 = [r[0] for r in await cur.fetchall()]
            assert not any(c.startswith("avatar_") for c in cols_after_008)

            await cur.execute(f"SHOW CREATE TABLE `{db_fresh}`.`wisp_employees`")
            fresh_ddl = (await cur.fetchone())[1]
            await cur.execute(f"SHOW CREATE TABLE `{db_mig}`.`wisp_employees`")
            mig_ddl = (await cur.fetchone())[1]
            assert mig_ddl == fresh_ddl
    finally:
        async with conn.cursor() as cur:
            for db_name in created:
                await cur.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
        conn.close()
