"""T-016 认证体系集成测试：严格 6 位 ASCII PIN、ZSET 租约有界限流、迟到/重复/超时/取消安全、Uvicorn 代理策略、原子隔离 CLI 安全交付与 7 天滑动会话。"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import uvicorn
from httpx import ASGITransport, AsyncClient

from pydantic import SecretStr

from app.cli import provision_pin
from app.config import PROJECT_ROOT, Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.model import ConflictError
from app.repository.employee import EmployeeRepository
from app.repository.employee_pin import EmployeePinRepository, compute_pin_hash
from app.service.auth import RedisWebSocketTicketStore
from app.service.auth_adapters.web_pin import WebPinAuthAdapter
from app.service.errors import ServiceUnavailableError

_SECRET = "t016-auth-integration-secret-key-min-32"
_API = "/artisan-engine/wisp/api"

_CLI_STRIPPED_PREFIXES = (
    "MYSQL_",
    "REDIS_",
    "AUTH_",
    "APP_",
    "NEO4J_",
    "WISP_",
    "HY_MEMORY_",
    "LLM_",
    "VOICE_",
    "DINGTALK_",
    "FEISHU_",
)
_CLI_STRIPPED_KEYS = {"DATA_DIR", "LOG_LEVEL", "ACCESS_TOKEN_EXPIRE_MINUTES"}


def _isolated_cli_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """剥离父进程一切业务/数据库/认证环境变量，确保 CLI 测试绝不会覆盖临时 --env-file 或触碰业务库。"""
    clean = {
        k: v
        for k, v in os.environ.items()
        if k not in _CLI_STRIPPED_KEYS and not k.startswith(_CLI_STRIPPED_PREFIXES)
    }
    if extra:
        clean.update(extra)
    return clean


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
    *,
    session_ttl: int = 604800,
    max_attempts: int = 5,
    lockout_seconds: int = 900,
    global_max_attempts: int = 0,
    trusted_proxy_cidrs: tuple[str, ...] = (),
    enabled_providers: tuple[str, ...] = ("web_pin",),
    dingtalk_enabled: bool = False,
    feishu_enabled: bool = False,
) -> Settings:
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
        redis=redis.settings,
        auth=AuthSettings(
            session_ttl_seconds=session_ttl,
            enabled_providers=enabled_providers,
            pin_max_attempts=max_attempts,
            pin_lockout_seconds=lockout_seconds,
            pin_global_max_attempts=global_max_attempts,
            trusted_proxy_cidrs=trusted_proxy_cidrs,
            dingtalk_enabled=dingtalk_enabled,
            dingtalk_corp_id="corp-demo" if dingtalk_enabled else "",
            dingtalk_app_key="key-demo" if dingtalk_enabled else "",
            dingtalk_app_secret="secret-must-not-leak" if dingtalk_enabled else "",
            feishu_enabled=feishu_enabled,
            feishu_app_id="cli_demo" if feishu_enabled else "",
            feishu_app_secret="feishu-secret-must-not-leak" if feishu_enabled else "",
        ),
        wisp=WispPolicySettings(
            max_hops=3,
            voice_proactive_enabled=True,
            voice_cooldown_seconds=5,
            guidance_max_active=5,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )


async def _dump_redis_keys_and_values(redis: RedisResource) -> dict[str, str]:
    client = redis.require_client()
    out: dict[str, str] = {}
    prefix = redis.settings.key_prefix
    async for key in client.scan_iter(match=f"{prefix}:*", count=200):
        ktype = await client.type(key)
        if ktype == "zset":
            out[key] = json.dumps(await client.zrange(key, 0, -1, withscores=True))
        elif ktype == "string":
            val = await client.get(key)
            out[key] = "" if val is None else str(val)
        else:
            out[key] = f"<{ktype}>"
    return out


def _write_cli_env(tmp_path: Path, mysql: MySQLResource, *, secret: str = _SECRET) -> Path:
    env_file = tmp_path / "cli.env"
    env_file.write_text(
        f"MYSQL_HOST={mysql.settings.host}\n"
        f"MYSQL_PORT={mysql.settings.port}\n"
        f"MYSQL_DATABASE={mysql.settings.database}\n"
        f"MYSQL_USER={mysql.settings.user}\n"
        f"MYSQL_PASSWORD={mysql.settings.password.get_secret_value()}\n"
        f"AUTH_SECRET_KEY={secret}\n",
        encoding="utf-8",
    )
    os.chmod(env_file, 0o600)
    return env_file


@pytest.mark.asyncio
async def test_providers_pin_login_sliding_ttl_logout_me_dnd_and_zero_plaintext(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    emp, pin_rec, generated_plain, deduplicated = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t016-alice",
        display_name="张灵犀",
        department="交付中心",
        title="负责人",
        pin="000123",
    )
    assert generated_plain is None and deduplicated is False
    assert pin_rec.pin_hash == compute_pin_hash(secret_key=_SECRET, pin="000123")
    assert "000123" not in pin_rec.pin_hash

    app = create_app(
        settings=_make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path,
            enabled_providers=("web_pin", "dingtalk_h5", "feishu_h5"),
        ),
        manage_db_lifespan=True,
    )
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            p_resp = await client.get(f"{_API}/auth/providers")
            assert p_resp.status_code == 200 and "secret" not in p_resp.text.lower()
            assert [p["provider"] for p in p_resp.json()["providers"]] == ["web_pin"]

            for bad_pin in ("12ab56", " 000123", "000123 ", "000123\n", "０００１２３", "١٢٣٤٥٦"):
                bad_fmt = await client.post(
                    f"{_API}/auth/login",
                    json={"provider": "web_pin", "payload": {"pin": bad_pin}},
                )
                assert bad_fmt.status_code == 422 and bad_fmt.json()["code"] == "invalid_pin_format"
                assert bad_pin not in bad_fmt.text
            assert await _dump_redis_keys_and_values(isolated_redis) == {}

            login_resp = await client.post(
                f"{_API}/auth/login",
                json={"provider": "web_pin", "payload": {"pin": "000123"}},
            )
            assert login_resp.status_code == 200
            data = login_resp.json()
            token = data["token"]
            assert data["expires_in_seconds"] == 604800
            assert "is_approver" not in data["employee"]

            dump = await _dump_redis_keys_and_values(isolated_redis)
            assert len(dump) == 2
            session_keys = [k for k in dump if ":session:" in k]
            active_keys = [k for k in dump if ":active-session:" in k]
            assert len(session_keys) == 1
            assert active_keys == [f"{isolated_redis.key('active-session', emp.employee_id)}"]
            session_key, active_key = session_keys[0], active_keys[0]
            assert dump[active_key] == session_key.rsplit(":session:", 1)[1]
            for k, v in dump.items():
                assert token not in k and token not in v
                assert "000123" not in k and "000123" not in v

            r_client = isolated_redis.require_client()
            await r_client.expire(session_key, 120)
            await r_client.expire(active_key, 120)
            headers = {"Authorization": f"Bearer {token}"}
            me_resp = await client.get(f"{_API}/me", headers=headers)
            assert me_resp.status_code == 200
            assert "is_approver" not in me_resp.json()
            assert await r_client.ttl(session_key) > 600000
            assert await r_client.ttl(active_key) > 600000

            dnd_resp = await client.patch(f"{_API}/me/voice-dnd", headers=headers, json={"voice_dnd": True})
            assert dnd_resp.status_code == 200 and dnd_resp.json()["voice_dnd"] is True
            reloaded = await EmployeeRepository(isolated_mysql).get_by_id(emp.employee_id)
            assert reloaded is not None and reloaded.voice_dnd is True

            out_resp = await client.post(f"{_API}/auth/logout", headers=headers)
            assert out_resp.status_code == 200 and out_resp.json() == {"logged_out": True}
            assert await r_client.exists(session_key) == 0
            assert await r_client.exists(active_key) == 0
            assert (await client.get(f"{_API}/me", headers=headers)).status_code == 401


@pytest.mark.asyncio
async def test_one_time_pin_concurrent_unique_and_inactive_rejection(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t016-once",
        display_name="一次码员工",
        pin="739104",
        one_time=True,
        expires_hours=1,
    )
    await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t016-once",
        pin="111222",
        one_time=False,
        revoke_existing=False,
    )
    pin_repo = EmployeePinRepository(isolated_mysql)
    await pin_repo.create_pin(
        employee_id=emp.employee_id,
        pin_hash=compute_pin_hash(secret_key=_SECRET, pin="999888"),
        expires_at=datetime.now(timezone.utc) - timedelta(seconds=10),
    )

    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, max_attempts=20),
        manage_db_lifespan=True,
    )
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resps = await asyncio.gather(
                *[
                    client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "739104"}})
                    for _ in range(6)
                ]
            )
            assert sorted(r.status_code for r in resps) == [200, 401, 401, 401, 401, 401]
            token = next(r.json()["token"] for r in resps if r.status_code == 200)

            exp_resp = await client.post(
                f"{_API}/auth/login",
                json={"provider": "web_pin", "payload": {"pin": "999888"}},
            )
            assert exp_resp.status_code == 401 and exp_resp.json()["code"] == "invalid_pin"

            await EmployeeRepository(isolated_mysql).update_status(employee_id=emp.employee_id, status="inactive")
            me_inactive = await client.get(f"{_API}/me", headers={"Authorization": f"Bearer {token}"})
            assert me_inactive.status_code == 403 and me_inactive.json()["code"] == "employee_inactive"
            assert (await client.get(f"{_API}/me", headers={"Authorization": f"Bearer {token}"})).status_code == 401

            pin_inactive = await client.post(
                f"{_API}/auth/login",
                json={"provider": "web_pin", "payload": {"pin": "111222"}},
            )
            assert pin_inactive.status_code == 401 and pin_inactive.json()["code"] == "invalid_pin"


@pytest.mark.asyncio
async def test_pin_concurrent_bounded_rate_limit_success_lock_safety_exception_and_proxy_ip(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t016-rl",
        display_name="限流测试员",
        pin="654321",
    )

    app_default = create_app(
        settings=_make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path,
            max_attempts=5,
            lockout_seconds=1,
            enabled_providers=("web_pin", "dingtalk_h5", "feishu_h5"),
            dingtalk_enabled=True,
            feishu_enabled=True,
        ),
        manage_db_lifespan=True,
    )
    async with app_default.router.lifespan_context(app_default):
        async with AsyncClient(transport=ASGITransport(app=app_default), base_url="http://test") as client:
            p_resp = await client.get(f"{_API}/auth/providers")
            assert p_resp.status_code == 200
            assert "secret-must-not-leak" not in p_resp.text
            assert "feishu-secret-must-not-leak" not in p_resp.text

            for provider in ("dingtalk_h5", "feishu_h5"):
                for payload in ({"auth_code": "demo-code"}, {"access_token": "demo-at"}):
                    r = await client.post(f"{_API}/auth/login", json={"provider": provider, "payload": payload})
                    assert r.status_code == 503 and r.json()["code"] == "auth_provider_not_configured"

            unknown = await client.post(f"{_API}/auth/login", json={"provider": "unknown_sso", "payload": {}})
            assert unknown.status_code == 400 and unknown.json()["code"] == "unsupported_auth_provider"

            burst = await asyncio.gather(
                *[
                    client.post(
                        f"{_API}/auth/login",
                        headers={"X-Forwarded-For": f"198.51.100.{i}", "X-Real-IP": f"198.51.100.{i}"},
                        json={"provider": "web_pin", "payload": {"pin": "000000"}},
                    )
                    for i in range(1, 13)
                ]
            )
            c401 = [r for r in burst if r.status_code == 401]
            c429 = [r for r in burst if r.status_code == 429]
            assert len(c401) == 5 and len(c429) == 7
            for r in c429:
                assert r.json()["code"] == "pin_rate_limited" and int(r.headers["Retry-After"]) >= 1
            dump_after = await _dump_redis_keys_and_values(isolated_redis)
            assert not any(":pin-inflight:" in k for k in dump_after)

            r_client = isolated_redis.require_client()
            lock_keys = [k for k in dump_after if ":pin-lock:ip:" in k]
            assert len(lock_keys) == 1
            await r_client.pexpire(lock_keys[0], 350)
            subsec = await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "654321"}})
            assert subsec.status_code == 429 and int(subsec.headers["Retry-After"]) >= 1

            await asyncio.sleep(0.5)
            for _ in range(4):
                assert (await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "000000"}})).status_code == 401
            assert (await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "654321"}})).status_code == 200
            for _ in range(4):
                assert (await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "000000"}})).status_code == 401

            orig_verify = EmployeePinRepository.verify_and_consume_pin

            async def _verify_and_plant_lock(self, *, pin_hash: str):
                res = await orig_verify(self, pin_hash=pin_hash)
                await r_client.set(lock_keys[0], "1", px=1500)
                return res

            monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", _verify_and_plant_lock)
            assert (await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "654321"}})).status_code == 200
            assert await r_client.exists(lock_keys[0]) == 1
            monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", orig_verify)
            assert (await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "654321"}})).status_code == 429

            await asyncio.sleep(1.6)

            async def _verify_boom(self, *, pin_hash: str):
                _ = (self, pin_hash)
                raise RuntimeError("simulated db outage")

            monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", _verify_boom)
            with pytest.raises(RuntimeError, match="simulated db outage"):
                await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": "654321"}})
            monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", orig_verify)
            dump_err = await _dump_redis_keys_and_values(isolated_redis)
            assert not any(":pin-inflight:" in k or ":pin-fail:" in k for k in dump_err)

    r_client = isolated_redis.require_client()
    for k in list((await _dump_redis_keys_and_values(isolated_redis)).keys()):
        await r_client.delete(k)

    app_proxy = create_app(
        settings=_make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path,
            max_attempts=5,
            lockout_seconds=5,
            global_max_attempts=5,
            trusted_proxy_cidrs=("127.0.0.1/32",),
        ),
        manage_db_lifespan=True,
    )
    async with app_proxy.router.lifespan_context(app_proxy):
        async with AsyncClient(transport=ASGITransport(app=app_proxy), base_url="http://test") as client:
            proxy_burst = await asyncio.gather(
                *[
                    client.post(
                        f"{_API}/auth/login",
                        headers={"X-Forwarded-For": f"9.9.9.9, 203.0.113.{i}, 127.0.0.1"},
                        json={"provider": "web_pin", "payload": {"pin": "000000"}},
                    )
                    for i in range(1, 11)
                ]
            )
            assert sum(1 for r in proxy_burst if r.status_code == 401) == 5
            assert sum(1 for r in proxy_burst if r.status_code == 429) == 5
            assert not any(":pin-inflight:" in k for k in await _dump_redis_keys_and_values(isolated_redis))


@pytest.mark.asyncio
async def test_pin_zset_lease_late_duplicate_timeout_and_cancel_safety(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t016-lease",
        display_name="租约测试员",
        pin="314159",
    )
    pin_repo = EmployeePinRepository(isolated_mysql)
    adapter = WebPinAuthAdapter(
        pin_repo=pin_repo,
        redis=isolated_redis,
        secret_key=SecretStr(_SECRET),
        max_attempts=2,
        lockout_seconds=10,
        verify_timeout_seconds=0.15,
    )
    r_client = isolated_redis.require_client()

    # 1. 迟到结算与重复结算零副作用：旧预约过期后，新一批预约不受影响
    old_keys, old_args = await adapter._admit("198.51.100.7")
    # 强制把旧预约 score 置为已过期（模拟慢请求迟到）
    await r_client.zadd(old_keys[1], {old_args[1]: 1})
    new_keys, new_args = await adapter._admit("198.51.100.7")
    assert await adapter._settle_failure(old_keys, old_args) == 0
    assert await adapter._settle_success(old_keys, old_args) == 0
    assert await adapter._settle_abort(old_keys, old_args) == 0
    # 新的活跃预约仍在集合中，fail 计数未被迟到失败增加
    assert await r_client.zcard(new_keys[1]) == 1
    assert await r_client.get(new_keys[0]) is None

    # 重复结算同一有效 req_token 严格幂等（仅首次生效）
    assert await adapter._settle_failure(new_keys, new_args) == 1
    assert await r_client.get(new_keys[0]) == "1"
    assert await adapter._settle_failure(new_keys, new_args) == 0
    assert await r_client.get(new_keys[0]) == "1"
    await r_client.delete(new_keys[0], new_keys[1], new_keys[2])

    # 2. 核验超时：返回 503 auth_backend_timeout，预约释放，不累加 fail 计数
    orig_verify = EmployeePinRepository.verify_and_consume_pin

    async def _slow_verify(self, *, pin_hash: str):
        _ = (self, pin_hash)
        await asyncio.sleep(1.0)
        return None

    monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", _slow_verify)
    with pytest.raises(ServiceUnavailableError) as exc_to:
        await adapter.authenticate({"pin": "314159"}, client_ip="198.51.100.8")
    assert exc_to.value.status_code == 503 and exc_to.value.code == "auth_backend_timeout"
    dump_to = await _dump_redis_keys_and_values(isolated_redis)
    assert not any(":pin-inflight:" in k or ":pin-fail:" in k for k in dump_to)

    # 3. 并发在途任务被 cancel：抛出 CancelledError，仅释放自身预约，不误伤另一并发请求、不加 fail
    entered = asyncio.Event()
    release_other = asyncio.Event()

    async def _gated_verify(self, *, pin_hash: str):
        _ = (self, pin_hash)
        if not entered.is_set():
            entered.set()
            await asyncio.sleep(1.0)
        else:
            await release_other.wait()
        return await orig_verify(self, pin_hash=pin_hash)

    monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", _gated_verify)
    adapter2 = WebPinAuthAdapter(
        pin_repo=pin_repo,
        redis=isolated_redis,
        secret_key=SecretStr(_SECRET),
        max_attempts=2,
        lockout_seconds=10,
        verify_timeout_seconds=3.0,
    )
    t_cancel = asyncio.create_task(adapter2.authenticate({"pin": "314159"}, client_ip="198.51.100.9"))
    await asyncio.wait_for(entered.wait(), timeout=2.0)
    t_other = asyncio.create_task(adapter2.authenticate({"pin": "314159"}, client_ip="198.51.100.9"))
    await asyncio.sleep(0.05)
    t_cancel.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t_cancel
    release_other.set()
    res_other = await t_other
    assert res_other.employee.employee_id == "emp-t016-lease"
    monkeypatch.setattr(EmployeePinRepository, "verify_and_consume_pin", orig_verify)
    dump_cancel = await _dump_redis_keys_and_values(isolated_redis)
    assert not any(":pin-inflight:" in k or ":pin-fail:" in k for k in dump_cancel)


@pytest.mark.asyncio
async def test_uvicorn_no_proxy_headers_real_tcp_chain(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """实测真实 Uvicorn(proxy_headers=False) TCP 启动链不改写 peer，伪造 XFF 仍命中同一限流桶。"""
    dockerfile_text = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")
    main_text = (PROJECT_ROOT / "app" / "main.py").read_text(encoding="utf-8")
    assert "--no-proxy-headers" in dockerfile_text
    assert "proxy_headers=False" in main_text

    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, max_attempts=5, lockout_seconds=5),
        manage_db_lifespan=True,
    )
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.listen(64)

    config = uvicorn.Config(app, host="127.0.0.1", port=port, proxy_headers=False, log_level="warning")
    server = uvicorn.Server(config)

    thread = threading.Thread(target=lambda: server.run(sockets=[sock]), daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert server.started

        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            statuses = []
            for i in range(6):
                r = await client.post(
                    f"{_API}/auth/login",
                    headers={"X-Forwarded-For": f"198.51.100.{i + 1}"},
                    json={"provider": "web_pin", "payload": {"pin": "000000"}},
                )
                statuses.append(r.status_code)
            assert statuses == [401, 401, 401, 401, 401, 429]
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)
        sock.close()


@pytest.mark.asyncio
async def test_atomic_provision_pin_idempotency_no_resurrect_and_safe_cli(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    pin_repo = EmployeePinRepository(isolated_mysql)

    for bad_pin in (" 123456", "123456 ", "123456\n", "１２３４５６"):
        with pytest.raises(ValueError):
            await provision_pin(
                isolated_mysql, secret_key=_SECRET, employee_id="emp-bad-pin", display_name="非法", pin=bad_pin
            )
    assert await emp_repo.get_by_id("emp-bad-pin") is None

    alice, alice_pin, _, dedup1 = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-atom-a",
        display_name="王保留",
        auth_subject="corp|atom-a",
        wisp_tree_id="tree-atom-a",
        department="安全部",
        title="总监",
        aliases=("Wang",),
        pin="246810",
        one_time=False,
    )
    assert dedup1 is False
    await emp_repo.update_status(employee_id=alice.employee_id, status="inactive")

    with pytest.raises(ConflictError) as exc_new:
        await provision_pin(
            isolated_mysql, secret_key=_SECRET, employee_id="emp-atom-ghost", display_name="不应存在", pin="246810"
        )
    assert exc_new.value.code == "pin_hash_conflict"
    assert await emp_repo.get_by_id("emp-atom-ghost") is None

    bob, bob_pin, _, _ = await provision_pin(
        isolated_mysql, secret_key=_SECRET, employee_id="emp-atom-b", display_name="李原名", department="原部门", pin="135790"
    )
    with pytest.raises(ConflictError):
        await provision_pin(
            isolated_mysql, secret_key=_SECRET, employee_id=bob.employee_id, display_name="李篡改", department="篡改部门", pin="246810"
        )
    bob_reloaded = await emp_repo.get_by_id(bob.employee_id)
    assert bob_reloaded is not None and bob_reloaded.display_name == "李原名" and bob_reloaded.department == "原部门"

    # 模拟 on_before_commit 写盘失败 -> 整事务回滚，bob 原有效 PIN 不被吊销、新随机 PIN 未写入
    def _fail_write(_plain: str) -> None:
        raise OSError("simulated disk full")

    with pytest.raises(OSError, match="simulated disk full"):
        await provision_pin(
            isolated_mysql,
            secret_key=_SECRET,
            employee_id=bob.employee_id,
            revoke_existing=True,
            on_before_commit=_fail_write,
        )
    bob_pins = await pin_repo.list_by_employee(employee_id=bob.employee_id)
    assert len(bob_pins) == 1 and bob_pins[0].pin_id == bob_pin.pin_id and bob_pins[0].revoked_at is None

    alice_again, alice_pin_again, gen_again, dedup2 = await provision_pin(
        isolated_mysql, secret_key=_SECRET, employee_id=alice.employee_id, pin="246810", one_time=False
    )
    assert dedup2 is True and gen_again is None and alice_pin_again.pin_id == alice_pin.pin_id
    assert alice_again.display_name == "王保留" and alice_again.status == "inactive"

    with pytest.raises(ConflictError) as exc_mismatch:
        await provision_pin(
            isolated_mysql, secret_key=_SECRET, employee_id=alice.employee_id, pin="246810", one_time=True
        )
    assert exc_mismatch.value.code == "pin_parameter_mismatch"

    await pin_repo.revoke_active_pins_for_employee(employee_id=alice.employee_id)
    with pytest.raises(ConflictError) as exc_rev:
        await provision_pin(isolated_mysql, secret_key=_SECRET, employee_id=alice.employee_id, pin="246810")
    assert exc_rev.value.code == "pin_already_spent"

    _, once_pin, _, _ = await provision_pin(
        isolated_mysql, secret_key=_SECRET, employee_id=bob.employee_id, pin="556677", one_time=True
    )
    assert await pin_repo.verify_and_consume_pin(pin_hash=once_pin.pin_hash) is not None
    with pytest.raises(ConflictError) as exc_used:
        await provision_pin(
            isolated_mysql, secret_key=_SECRET, employee_id=bob.employee_id, pin="556677", one_time=True
        )
    assert exc_used.value.code == "pin_already_spent"

    await pin_repo.create_pin(
        employee_id=bob.employee_id,
        pin_hash=compute_pin_hash(secret_key=_SECRET, pin="445566"),
        expires_at=datetime.now(timezone.utc) - timedelta(seconds=10),
    )
    with pytest.raises(ConflictError) as exc_exp:
        await provision_pin(isolated_mysql, secret_key=_SECRET, employee_id=bob.employee_id, pin="445566")
    assert exc_exp.value.code == "pin_already_spent"

    # CLI 子进程测试：全部剥离父进程 MYSQL_*/REDIS_*/AUTH_* 等变量，并故意注入污染值验证不会被读取
    env_file = _write_cli_env(tmp_path, isolated_mysql)
    py = sys.executable
    cli_env = _isolated_cli_env()

    # 目标文件已存在：拒绝且原文件字节 100% 不变、DB 未写入
    existing_file = tmp_path / "keep-me.txt"
    existing_bytes = b"ORIGINAL_PROTECTED_BYTES_12345\n"
    existing_file.write_bytes(existing_bytes)
    p_exists = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-exists",
            "--display-name", "不应创建",
            "--pin-output-file", str(existing_file),
            "--env-file", str(env_file),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
    )
    assert p_exists.returncode != 0 and json.loads(p_exists.stderr)["code"] == "output_file_exists"
    assert existing_file.exists() and existing_file.read_bytes() == existing_bytes
    assert await emp_repo.get_by_id("emp-cli-exists") is None

    # --pin 与 --pin-output-file 冲突（指向已存在文件）：在任何文件/DB 操作前拒绝，原文件字节不变
    p_opt_conflict = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-opt-conflict",
            "--display-name", "不应创建",
            "--pin", "007788",
            "--pin-output-file", str(existing_file),
            "--env-file", str(env_file),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
    )
    assert p_opt_conflict.returncode != 0 and json.loads(p_opt_conflict.stderr)["code"] == "pin_option_conflict"
    assert existing_file.exists() and existing_file.read_bytes() == existing_bytes
    assert await emp_repo.get_by_id("emp-cli-opt-conflict") is None

    # 指定 --pin 且不带 --pin-output-file：stdout 零明文
    p_spec = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-1",
            "--display-name", "命令行员工",
            "--pin", "009988",
            "--env-file", str(env_file),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "009988" not in p_spec.stdout and "pin" not in json.loads(p_spec.stdout)

    # 非交互终端随机 PIN 缺少 --pin-output-file -> 拒绝、无 Traceback、不写库
    p_refuse = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-refused",
            "--display-name", "不应创建",
            "--env-file", str(env_file),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
    )
    assert p_refuse.returncode != 0 and "Traceback" not in p_refuse.stderr
    assert json.loads(p_refuse.stderr)["code"] == "non_tty_random_pin_rejected"
    assert await emp_repo.get_by_id("emp-cli-refused") is None

    # 随机 PIN + --pin-output-file 独占写入 0600 文件，stdout 零明文且可登录
    out_file = tmp_path / "issued-pin.txt"
    p_file = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-2",
            "--display-name", "安全交付员工",
            "--pin-output-file", str(out_file),
            "--env-file", str(env_file),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert out_file.exists() and (out_file.stat().st_mode & 0o777) == 0o600
    issued_pin = out_file.read_text(encoding="ascii").strip()
    assert len(issued_pin) == 6 and issued_pin.isdigit() and issued_pin not in p_file.stdout

    # 跨员工冲突错误脱敏无堆栈
    p_conflict = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-conflict",
            "--display-name", "冲突员工",
            "--pin", "009988",
            "--env-file", str(env_file),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
    )
    assert p_conflict.returncode != 0 and "Traceback" not in p_conflict.stderr and "009988" not in p_conflict.stderr
    assert json.loads(p_conflict.stderr)["code"] == "pin_hash_conflict"
    assert await emp_repo.get_by_id("emp-cli-conflict") is None

    # 非法 .env 配置触发 ValueError：不得回显原始 str(exc) 或哨兵值，且不留空输出文件
    bad_env = tmp_path / "bad.env"
    bad_env.write_text("MYSQL_PORT=SENTINEL_BAD_PORT_VALUE\nAUTH_SECRET_KEY=dummy-secret\n", encoding="utf-8")
    os.chmod(bad_env, 0o600)
    bad_out = tmp_path / "should-be-cleaned.txt"
    p_bad_env = subprocess.run(
        [
            py, "-m", "app.cli", "provision-pin",
            "--employee-id", "emp-cli-badenv",
            "--display-name", "不应创建",
            "--pin-output-file", str(bad_out),
            "--env-file", str(bad_env),
        ],
        cwd=PROJECT_ROOT,
        env=cli_env,
        capture_output=True,
        text=True,
    )
    assert p_bad_env.returncode != 0
    assert "Traceback" not in p_bad_env.stderr
    assert "SENTINEL_BAD_PORT_VALUE" not in p_bad_env.stderr
    assert json.loads(p_bad_env.stderr)["code"] == "invalid_input"
    assert not bad_out.exists()

    app = create_app(settings=_make_settings(isolated_mysql, isolated_redis, tmp_path), manage_db_lifespan=True)
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            ok = await client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": issued_pin}})
            assert ok.status_code == 200 and ok.json()["employee"]["employee_id"] == "emp-cli-2"


@pytest.mark.asyncio
async def test_redis_ws_ticket_getdel_atomic_single_use_and_no_plaintext(
    isolated_redis: RedisResource,
) -> None:
    store = RedisWebSocketTicketStore(isolated_redis, ttl_seconds=30)
    ticket, ttl = await store.issue(
        employee_id="emp-ws-1",
        auth_subject="sub-ws-1",
        provider="web_pin",
        session_hash="hash-ws-1",
    )
    assert ttl == 30

    dump = await _dump_redis_keys_and_values(isolated_redis)
    assert len(dump) == 1
    for k, v in dump.items():
        assert ticket not in k and ticket not in v and ":ws-ticket:" in k

    results = await asyncio.gather(*[store.consume(ticket) for _ in range(8)])
    assert [r for r in results if r is not None] == [("emp-ws-1", "sub-ws-1", "web_pin", "none", "hash-ws-1")]
