"""T-051 单端唯一登录（后登踢前）全链路测试：Redis 原子互踢、票据绑定 session_hash、延迟退出安全、真实 Uvicorn WS 4409 / SSE session.replaced 与 10 路并发登录。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import socket
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from presence import Turn
from starlette.websockets import WebSocketDisconnect
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from app.cli import provision_pin
from app.config import Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.voice import VoiceSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.model import EmployeeRecord
from app.router.voice import voice_websocket
from app.service.auth import (
    AuthenticatedEmployee,
    RedisSessionStore,
    RedisWebSocketTicketStore,
    WS_APP_SUBPROTOCOL,
    WS_TICKET_SUBPROTOCOL_PREFIX,
)
from app.service.voice import VoiceBridgeRegistry, WispVoiceHandler
from tests.fakes import FakeChatProvider, FakeHyMemoryClient, make_fake_hy_memory_factory

_SECRET = "t051-single-device-session-secret-32b"
_API = "/artisan-engine/wisp/api"
_PIN = "246810"


def _sha256_hex(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
    *,
    voice_enabled: bool = True,
    pin_max_attempts: int = 5,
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
            session_ttl_seconds=604800,
            enabled_providers=("web_pin",),
            pin_max_attempts=pin_max_attempts,
            pin_lockout_seconds=900,
        ),
        wisp=WispPolicySettings(
            max_hops=3,
            voice_proactive_enabled=False,
            voice_cooldown_seconds=60,
            guidance_max_active=5,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
        voice=VoiceSettings(
            enabled=voice_enabled,
            asr_provider="fake" if voice_enabled else "",
            tts_provider="fake" if voice_enabled else "",
            vad_provider="fake" if voice_enabled else "silero",
            max_concurrent_sessions=10,
            ws_ticket_ttl_seconds=30,
        ),
    )


async def _dump_redis(redis: RedisResource) -> dict[str, str]:
    client = redis.require_client()
    out: dict[str, str] = {}
    async for key in client.scan_iter(match=f"{redis.settings.key_prefix}:*", count=200):
        out[str(key)] = str(await client.get(key))
    return out


async def _login_pin_async(client: AsyncClient, pin: str = _PIN) -> httpx.Response:
    return await client.post(
        f"{_API}/auth/login",
        json={"provider": "web_pin", "payload": {"pin": pin}},
    )


def _parse_sse_events(raw_text: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    for block in raw_text.replace("\r\n", "\n").split("\n\n"):
        if not block.strip() or block.lstrip().startswith(":"):
            continue
        event_name = ""
        data_lines: list[str] = []
        for line in block.split("\n"):
            if line.startswith("event:"):
                event_name = line[len("event:") :].strip()
            elif line.startswith("data:"):
                data_lines.append(line[len("data:") :].strip())
        if event_name and data_lines:
            events.append((event_name, json.loads("\n".join(data_lines))))
    return events


async def _collect_sse_until_end(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    ready_event: asyncio.Event,
    *,
    timeout: float = 5.0,
) -> tuple[int, str]:
    chunks: list[str] = []
    async with client.stream("GET", url, headers=headers, timeout=timeout) as resp:
        status = resp.status_code
        async for chunk in resp.aiter_text():
            chunks.append(chunk)
            if "event: ready" in "".join(chunks):
                ready_event.set()
    return status, "".join(chunks)


async def _wait_until(predicate: Any, *, timeout: float = 3.0, step: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("等待状态就绪超时")
        await asyncio.sleep(step)


@asynccontextmanager
async def _run_uvicorn_same_loop(app: Any) -> AsyncIterator[int]:
    """在当前测试事件循环内启动真实 Uvicorn loopback 服务（127.0.0.1:0），避免跨线程事件循环冲突。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.listen(64)

    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        await _wait_until(lambda: server.started, timeout=5.0)
        yield port
    finally:
        server.should_exit = True
        with suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(serve_task, timeout=5.0)
        if not serve_task.done():
            serve_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await serve_task
        sock.close()


async def _ws_handshake_welcome(ws: Any) -> None:
    hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
    assert hello["type"] == "hello"
    await ws.send(json.dumps({"type": "begin"}))
    welcome = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
    assert welcome["type"] == "welcome"


async def _await_ws_close(ws: Any, *, timeout: float = 3.0) -> tuple[int, str]:
    """跳过 presence 握手后的常规状态帧，等待并返回实际 WebSocket 关闭码与 reason。"""
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError("等待 WebSocket 关闭帧超时")
        try:
            await asyncio.wait_for(ws.recv(), timeout=remaining)
        except ConnectionClosed as exc:
            assert exc.rcvd is not None
            return exc.rcvd.code, exc.rcvd.reason


@pytest.mark.asyncio
async def test_scenario_a_http_kicking_and_dual_key_sliding_ttl(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """场景 A：设备 B 登录后设备 A 的 Token 立刻在 /me、/chat/stream、/voice/ticket 返回 401；B 正常 200 且无 session_hash 泄露；双键同步滑动续期。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-a",
        display_name="单端测试甲",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            login_a = await _login_pin_async(client)
            assert login_a.status_code == 200
            assert "session_hash" not in login_a.text
            token_a = login_a.json()["token"]
            hash_a = _sha256_hex(token_a)

            login_b = await _login_pin_async(client)
            assert login_b.status_code == 200
            assert "session_hash" not in login_b.text
            token_b = login_b.json()["token"]
            hash_b = _sha256_hex(token_b)
            assert token_a != token_b and hash_a != hash_b

            headers_a = {"Authorization": f"Bearer {token_a}"}
            headers_b = {"Authorization": f"Bearer {token_b}"}

            assert (await client.get(f"{_API}/me", headers=headers_a)).status_code == 401
            assert (
                await client.post(
                    f"{_API}/chat/stream",
                    headers=headers_a,
                    json={"message": "被踢设备尝试发言"},
                )
            ).status_code == 401
            assert (await client.post(f"{_API}/voice/ticket", headers=headers_a)).status_code == 401

            me_b = await client.get(f"{_API}/me", headers=headers_b)
            assert me_b.status_code == 200
            assert "session_hash" not in me_b.json()
            assert "session_hash" not in me_b.text
            assert (await client.post(f"{_API}/voice/ticket", headers=headers_b)).status_code == 200

            dump = await _dump_redis(isolated_redis)
            session_keys = [k for k in dump if ":session:" in k]
            active_keys = [k for k in dump if ":active-session:" in k]
            ticket_keys = [k for k in dump if ":ws-ticket:" in k]
            expected_session_b = isolated_redis.key("session", hash_b)
            expected_active = isolated_redis.key("active-session", emp.employee_id)
            assert len(ticket_keys) == 1
            assert len(dump) == 3
            assert session_keys == [expected_session_b]
            assert active_keys == [expected_active]
            assert dump[expected_active] == hash_b
            assert isolated_redis.key("session", hash_a) not in dump
            for k, v in dump.items():
                assert token_a not in k and token_a not in v
                assert token_b not in k and token_b not in v

            r_client = isolated_redis.require_client()
            await r_client.expire(expected_session_b, 90)
            await r_client.expire(expected_active, 90)
            assert (await client.get(f"{_API}/me", headers=headers_b)).status_code == 200
            assert await r_client.ttl(expected_session_b) > 600000
            assert await r_client.ttl(expected_active) > 600000

            # B3(c)：活跃设备 B 调用 /chat/stream 正常返回 200 且含 task.completed，零 token/hash/session_hash 泄露。
            chat_b = await client.post(
                f"{_API}/chat/stream",
                headers=headers_b,
                json={"message": "活跃设备正常对话"},
            )
            assert chat_b.status_code == 200
            chat_events = _parse_sse_events(chat_b.text)
            assert any(name == "task.completed" for name, _ in chat_events)
            for secret in (token_a, token_b, hash_a, hash_b, "session_hash"):
                assert secret not in chat_b.text

            # B3(c)：错误/篡改摘要的 Bearer Token 返回 401 且响应不回显令牌、摘要或 session_hash。
            tampered_token = f"{token_b}x"
            tampered_hash = _sha256_hex(tampered_token)
            tampered_resp = await client.get(
                f"{_API}/me",
                headers={"Authorization": f"Bearer {tampered_token}"},
            )
            assert tampered_resp.status_code == 401
            for secret in (tampered_token, tampered_hash, token_b, hash_b, "session_hash"):
                assert secret not in tampered_resp.text


@pytest.mark.asyncio
async def test_scenario_b_pre_issued_and_unbound_ws_tickets_rejected_4401(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """场景 B：设备 A 在 B 登录前签发的 WS 票据在 B 登录后连 /voice/ws 被 4401 拒绝；缺失 session_hash 的票据同样被 4401 拒绝。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-b",
        display_name="单端测试乙",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    with TestClient(app) as client:
        login_a = client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
        assert login_a.status_code == 200
        token_a = login_a.json()["token"]

        t_resp = client.post(f"{_API}/voice/ticket", headers={"Authorization": f"Bearer {token_a}"})
        assert t_resp.status_code == 200
        ticket_a = t_resp.json()["ticket"]

        login_b = client.post(f"{_API}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
        assert login_b.status_code == 200

        with pytest.raises(WebSocketDisconnect) as exc_replaced:
            with client.websocket_connect(
                f"{_API}/voice/ws",
                subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_a}"],
            ) as ws:
                ws.receive_text()
        assert exc_replaced.value.code == 4401
        assert exc_replaced.value.reason == "unauthorized"
        assert ticket_a not in exc_replaced.value.reason

    # 无 session_hash 的旧格式票据必须拒绝，不能绕过单端唯一校验。
    ticket_store = RedisWebSocketTicketStore(isolated_redis, ttl_seconds=30)
    legacy_ticket, _ = await ticket_store.issue(
        employee_id=emp.employee_id,
        auth_subject=emp.auth_subject,
        provider="web_pin",
        session_hash=None,
    )
    with TestClient(app) as client:
        with pytest.raises(WebSocketDisconnect) as exc_legacy:
            with client.websocket_connect(
                f"{_API}/voice/ws",
                subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{legacy_ticket}"],
            ) as ws:
                ws.receive_text()
        assert exc_legacy.value.code == 4401
        assert exc_legacy.value.reason == "unauthorized"
        assert legacy_ticket not in exc_legacy.value.reason


@pytest.mark.asyncio
async def test_scenario_c_delayed_logout_safety_and_active_logout_eviction(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """场景 C：A 延迟退出不影响 B 的会话/Redis/WS/SSE；直接 revoke(token_A) 竞态不删 B 活跃键；B 正常退出删双键并关闭 WS(4401/logged_out) 与 SSE(session.replaced/logged_out)。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-c",
        display_name="单端测试丙",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with _run_uvicorn_same_loop(app) as port:
        base_http = f"http://127.0.0.1:{port}{_API}"
        base_ws = f"ws://127.0.0.1:{port}{_API}/voice/ws"
        async with httpx.AsyncClient(timeout=5.0) as http:
            login_a = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            assert login_a.status_code == 200
            token_a = login_a.json()["token"]

            login_b = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            assert login_b.status_code == 200
            token_b = login_b.json()["token"]
            hash_b = _sha256_hex(token_b)

            headers_a = {"Authorization": f"Bearer {token_a}"}
            headers_b = {"Authorization": f"Bearer {token_b}"}

            # 设备 B 建立活跃 SSE 与活跃 WS。
            sse_ready = asyncio.Event()
            sse_task = asyncio.create_task(
                _collect_sse_until_end(http, f"{base_http}/events/stream", headers_b, sse_ready)
            )
            await asyncio.wait_for(sse_ready.wait(), timeout=3.0)

            ws_b = await ws_connect(base_ws, additional_headers=headers_b)
            try:
                await _ws_handshake_welcome(ws_b)
                await _wait_until(lambda: emp.employee_id in app.state.voice_registry._active)
                handler_b = app.state.voice_registry._active[emp.employee_id].handler

                # 1. A 延迟调用 POST /auth/logout -> 401，绝不影响 B。
                delayed_out = await http.post(f"{base_http}/auth/logout", headers=headers_a)
                assert delayed_out.status_code == 401
                assert not sse_task.done()
                assert not handler_b.is_evicted
                assert (await http.get(f"{base_http}/me", headers=headers_b)).status_code == 200

                # 2. 直接调用 RedisSessionStore.revoke(token_A, employee_id=...) 模拟底层竞态，B 双键与鉴权必须完好。
                store = RedisSessionStore(isolated_redis, ttl_seconds=604800)
                await store.revoke(token_a, employee_id=emp.employee_id)
                active_key = isolated_redis.key("active-session", emp.employee_id)
                session_key_b = isolated_redis.key("session", hash_b)
                r_client = isolated_redis.require_client()
                assert await r_client.get(active_key) == hash_b
                assert await r_client.exists(session_key_b) == 1
                assert (await http.get(f"{base_http}/me", headers=headers_b)).status_code == 200
                assert not sse_task.done()
                assert not handler_b.is_evicted

                # 3. 设备 B 正常退出：删双键、关 WS 4401(logged_out)、推 SSE session.replaced(logged_out) 并结束流。
                out_b = await http.post(f"{base_http}/auth/logout", headers=headers_b)
                assert out_b.status_code == 200 and out_b.json() == {"logged_out": True}
                assert await r_client.exists(active_key) == 0
                assert await r_client.exists(session_key_b) == 0

                close_code, close_reason = await _await_ws_close(ws_b, timeout=3.0)
                assert close_code == 4401
                assert close_reason == "logged_out"

                sse_status, sse_raw = await asyncio.wait_for(sse_task, timeout=3.0)
                assert sse_status == 200
                events = _parse_sse_events(sse_raw)
                assert [name for name, _ in events] == ["ready", "session.replaced"]
                assert events[1][1] == {"reason": "logged_out"}
                assert token_b not in sse_raw and hash_b not in sse_raw
                assert (await http.get(f"{base_http}/me", headers=headers_b)).status_code == 401
            finally:
                with suppress(Exception):
                    await ws_b.close()
                if not sse_task.done():
                    sse_task.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await sse_task


@pytest.mark.asyncio
async def test_scenario_d_real_uvicorn_ws_4409_sse_replaced_and_second_tab(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """场景 D（真实 Uvicorn loopback）：B 登录踢断 A 的 SSE（session.replaced）与 WS（4409）且旧 handler 忽略后续 on_turn；同会话第二标签页 WS 以 4409 踢断第一标签页且清理不误删新连接。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-d",
        display_name="单端测试丁",
        pin=_PIN,
        one_time=False,
    )
    chat = FakeChatProvider()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with _run_uvicorn_same_loop(app) as port:
        base_http = f"http://127.0.0.1:{port}{_API}"
        base_ws = f"ws://127.0.0.1:{port}{_API}/voice/ws"
        async with httpx.AsyncClient(timeout=5.0) as http:
            # --- 子场景 D1：异端登录踢断旧 WS (4409) 与旧 SSE (session.replaced) ---
            login_a = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            assert login_a.status_code == 200
            token_a = login_a.json()["token"]
            hash_a = _sha256_hex(token_a)
            headers_a = {"Authorization": f"Bearer {token_a}"}

            sse_ready_a = asyncio.Event()
            sse_task_a = asyncio.create_task(
                _collect_sse_until_end(http, f"{base_http}/events/stream", headers_a, sse_ready_a)
            )
            await asyncio.wait_for(sse_ready_a.wait(), timeout=3.0)

            ws_a = await ws_connect(base_ws, additional_headers=headers_a)
            ws_b1 = None
            ws_b2 = None
            try:
                await _ws_handshake_welcome(ws_a)
                await _wait_until(
                    lambda: emp.employee_id in app.state.voice_registry._active
                    and app.state.voice_registry._active[emp.employee_id].session is not None
                )
                entry_a = app.state.voice_registry._active[emp.employee_id]
                handler_a = entry_a.handler
                session_a = entry_a.session
                assert session_a is not None

                login_b = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
                assert login_b.status_code == 200
                token_b = login_b.json()["token"]
                hash_b = _sha256_hex(token_b)
                headers_b = {"Authorization": f"Bearer {token_b}"}

                sse_status_a, sse_raw_a = await asyncio.wait_for(sse_task_a, timeout=3.0)
                assert sse_status_a == 200
                events_a = _parse_sse_events(sse_raw_a)
                assert [name for name, _ in events_a] == ["ready", "session.replaced"]
                assert events_a[1][1] == {"reason": "session_replaced"}
                for secret in (token_a, token_b, hash_a, hash_b):
                    assert secret not in sse_raw_a

                close_a_code, close_a_reason = await _await_ws_close(ws_a, timeout=3.0)
                assert close_a_code == 4409
                assert close_a_reason == "session_replaced"
                assert handler_a.is_evicted is True

                await handler_a.on_turn(
                    session_a,
                    Turn(text="被踢出后绝不应送入 LLM", language="zh", began=0.0, ended=1.0),
                )
                assert len(chat.calls) == 0

                # --- 子场景 D2：同会话打开第二个 /voice/ws 标签页踢断第一个 (4409)，且旧连接 finally 不误删新连接 ---
                ws_b1 = await ws_connect(base_ws, additional_headers=headers_b)
                await _ws_handshake_welcome(ws_b1)
                await _wait_until(lambda: emp.employee_id in app.state.voice_registry._active)
                handler_b1 = app.state.voice_registry._active[emp.employee_id].handler

                ws_b2 = await ws_connect(base_ws, additional_headers=headers_b)
                await _ws_handshake_welcome(ws_b2)
                await _wait_until(lambda: emp.employee_id in app.state.voice_registry._active)
                handler_b2 = app.state.voice_registry._active[emp.employee_id].handler
                assert handler_b2 is not handler_b1

                close_b1_code, close_b1_reason = await _await_ws_close(ws_b1, timeout=3.0)
                assert close_b1_code == 4409
                assert close_b1_reason == "session_replaced"

                # 等待 WS #1 处理器完成收尾，再确认注册表仍保留 WS #2。
                await _wait_until(lambda: handler_b1.is_closed and handler_b1.is_evicted)
                await asyncio.sleep(0.1)
                assert emp.employee_id in app.state.voice_registry._active
                assert app.state.voice_registry._active[emp.employee_id].handler is handler_b2
                assert not handler_b2.is_evicted
                assert ws_b2.state.name == "OPEN"
            finally:
                for ws in (ws_a, ws_b1, ws_b2):
                    if ws is not None:
                        with suppress(Exception):
                            await ws.close()
                if not sse_task_a.done():
                    sse_task_a.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await sse_task_a


@pytest.mark.asyncio
async def test_scenario_e_ten_way_concurrent_logins_keep_single_active_session(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """场景 E：10 路并发登录全部返回 200，Redis 仅剩恰好 1 个 session 且与 active-session 匹配，10 个 token 中恰好 1 个有效 200、其余 9 个 401。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-e",
        display_name="并发测试戊",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path,
            voice_enabled=False,
            pin_max_attempts=20,
        ),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            responses = await asyncio.gather(*[_login_pin_async(client) for _ in range(10)])
            assert all(resp.status_code == 200 for resp in responses)
            tokens = [resp.json()["token"] for resp in responses]
            assert len(set(tokens)) == 10

            dump = await _dump_redis(isolated_redis)
            session_keys = [k for k in dump if ":session:" in k]
            active_keys = [k for k in dump if ":active-session:" in k]
            expected_active = isolated_redis.key("active-session", emp.employee_id)
            assert len(session_keys) == 1
            assert active_keys == [expected_active]
            assert session_keys[0] == isolated_redis.key("session", dump[expected_active])

            statuses = [
                (await client.get(f"{_API}/me", headers={"Authorization": f"Bearer {tok}"})).status_code
                for tok in tokens
            ]
            assert statuses.count(200) == 1
            assert statuses.count(401) == 9


def _make_unit_employee(employee_id: str = "emp-t51-unit") -> EmployeeRecord:
    now = datetime.now(timezone.utc)
    return EmployeeRecord(
        employee_id=employee_id,
        display_name="单测员工",
        aliases=(),
        department="研发部",
        title="工程师",
        auth_subject=f"sub-{employee_id}",
        wisp_tree_id=f"tree-{employee_id}",
        voice_dnd=False,
        status="active",
        created_at=now,
        updated_at=now,
    )


def _make_unit_policy() -> WispPolicySettings:
    return WispPolicySettings(
        max_hops=3,
        voice_proactive_enabled=False,
        voice_cooldown_seconds=60,
        guidance_max_active=5,
    )


class _BlockingFakeTransport:
    """记录 close 调用并支持一次性阻塞屏障的假语音传输层。"""

    def __init__(
        self,
        *,
        close_started: asyncio.Event | None = None,
        close_release: asyncio.Event | None = None,
    ) -> None:
        self.closes: list[tuple[int, str]] = []
        self._close_started = close_started
        self._close_release = close_release
        self._blocked_once = False

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closes.append((code, reason))
        if not self._blocked_once and self._close_started is not None:
            self._blocked_once = True
            self._close_started.set()
            if self._close_release is not None:
                await self._close_release.wait()


class _FakeVoiceWebSocket:
    """用于确定性驱动 voice_websocket 的假 WebSocket（支持一次性 close 阻塞屏障）。"""

    def __init__(
        self,
        app: Any,
        *,
        headers: dict[str, str] | None = None,
        query_params: dict[str, str] | None = None,
        close_started: asyncio.Event | None = None,
        close_release: asyncio.Event | None = None,
    ) -> None:
        self.app = app
        self.headers = headers or {}
        self.query_params = query_params or {}
        self.accepted_subprotocols: list[str | None] = []
        self.closes: list[tuple[int, str]] = []
        self._close_started = close_started
        self._close_release = close_release
        self._blocked_once = False

    async def accept(self, subprotocol: str | None = None) -> None:
        self.accepted_subprotocols.append(subprotocol)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closes.append((code, reason))
        if not self._blocked_once and self._close_started is not None:
            self._blocked_once = True
            self._close_started.set()
            if self._close_release is not None:
                await self._close_release.wait()


class _FakePresenceRuntime:
    """记录进入 serve() 的 handler 序列并按事件控停。"""

    def __init__(self) -> None:
        self.entered_serve: list[WispVoiceHandler] = []
        self.stop_events: dict[int, asyncio.Event] = {}

    async def serve(self, transport: Any, *, handler: WispVoiceHandler) -> None:
        _ = transport
        stop = asyncio.Event()
        self.stop_events[id(handler)] = stop
        self.entered_serve.append(handler)
        await stop.wait()

    def release(self, handler: WispVoiceHandler) -> None:
        ev = self.stop_events.get(id(handler))
        if ev is not None:
            ev.set()

    def release_all(self) -> None:
        for ev in self.stop_events.values():
            ev.set()


class _FakeVoiceAuthService:
    """按每个假 WebSocket 控制鉴权结果与 is_session_hash_active 返回值。"""

    def __init__(
        self,
        emp: EmployeeRecord,
        *,
        hash_by_header: dict[str, str],
        active_hashes: set[str],
    ) -> None:
        self._emp = emp
        self._hash_by_header = hash_by_header
        self._active_hashes = active_hashes
        self.active_checks: list[tuple[str, str]] = []

    async def authenticate_websocket(self, websocket: Any) -> tuple[AuthenticatedEmployee, None, None]:
        key = websocket.headers.get("authorization", "")
        session_hash = self._hash_by_header[key]
        current = AuthenticatedEmployee(
            employee_id=self._emp.employee_id,
            auth_subject=self._emp.auth_subject,
            display_name=self._emp.display_name,
            department=self._emp.department,
            title=self._emp.title,
            wisp_tree_id=self._emp.wisp_tree_id,
            voice_dnd=self._emp.voice_dnd,
            auth_provider="web_pin",
            session_hash=session_hash,
        )
        return current, None, None

    async def is_session_hash_active(self, *, employee_id: str, session_hash: str) -> bool:
        self.active_checks.append((employee_id, session_hash))
        return session_hash in self._active_hashes


class _FakeEmployeeRepo:
    def __init__(self, emp: EmployeeRecord) -> None:
        self._emp = emp

    async def get_by_id(self, employee_id: str) -> EmployeeRecord | None:
        return self._emp if employee_id == self._emp.employee_id else None


@pytest.mark.asyncio
async def test_b1a_voice_overlapping_two_tab_handover_while_old_close_blocks() -> None:
    """B1(a)：旧连接 transport.close() 阻塞时并发接入 tab1/tab2，仅最终 tab2 进入 serve()，tab1 不进入且其 finally 不误删 tab2。"""
    emp = _make_unit_employee("emp-t51-b1a")
    fake_presence = _FakePresenceRuntime()
    registry = VoiceBridgeRegistry(presence_runtime=fake_presence)  # type: ignore[arg-type]
    same_hash = "c" * 64
    fake_auth = _FakeVoiceAuthService(
        emp,
        hash_by_header={
            "Bearer t0": same_hash,
            "Bearer t1": same_hash,
            "Bearer t2": same_hash,
        },
        active_hashes={same_hash},
    )
    app = SimpleNamespace(
        state=SimpleNamespace(
            auth_service=fake_auth,
            voice_registry=registry,
            employee_repo=_FakeEmployeeRepo(emp),
            agent_manager=SimpleNamespace(),
            relay_service=SimpleNamespace(),
            settings=SimpleNamespace(wisp=_make_unit_policy()),
            client_event_hub=None,
        )
    )

    close_0_started = asyncio.Event()
    release_0 = asyncio.Event()
    close_1_started = asyncio.Event()
    release_1 = asyncio.Event()

    ws_0 = _FakeVoiceWebSocket(
        app,
        headers={"authorization": "Bearer t0"},
        close_started=close_0_started,
        close_release=release_0,
    )
    ws_1 = _FakeVoiceWebSocket(
        app,
        headers={"authorization": "Bearer t1"},
        close_started=close_1_started,
        close_release=release_1,
    )
    ws_2 = _FakeVoiceWebSocket(app, headers={"authorization": "Bearer t2"})

    task_0 = asyncio.create_task(voice_websocket(ws_0))  # type: ignore[arg-type]
    task_1: asyncio.Task[None] | None = None
    task_2: asyncio.Task[None] | None = None
    try:
        await _wait_until(lambda: len(fake_presence.entered_serve) == 1)
        conn_0 = registry._active[emp.employee_id].handler
        assert fake_presence.entered_serve == [conn_0]

        # 启动 tab 1：摘除 conn_0 并在锁外阻塞等待 conn_0.close() 返回。
        task_1 = asyncio.create_task(voice_websocket(ws_1))  # type: ignore[arg-type]
        await asyncio.wait_for(close_0_started.wait(), timeout=3.0)
        conn_1 = registry._active[emp.employee_id].handler
        assert conn_1 is not conn_0
        assert conn_0.is_evicted is True

        # release_0 仍阻塞时启动 tab 2：锁已释放，tab 2 必须立刻接管并关闭 conn_1。
        task_2 = asyncio.create_task(voice_websocket(ws_2))  # type: ignore[arg-type]
        await asyncio.wait_for(close_1_started.wait(), timeout=3.0)
        conn_2 = registry._active[emp.employee_id].handler
        assert conn_2 is not conn_1 and conn_2 is not conn_0
        assert conn_1.is_evicted is True
        assert fake_presence.entered_serve == [conn_0]

        # 释放屏障并结束 conn_0 serve()，等待 conn_0 与 conn_1 完成 finally 清理。
        release_0.set()
        release_1.set()
        fake_presence.release(conn_0)
        await asyncio.wait_for(asyncio.gather(task_0, task_1), timeout=3.0)
        await _wait_until(lambda: conn_2 in fake_presence.entered_serve)

        assert fake_presence.entered_serve == [conn_0, conn_2]
        assert conn_1 not in fake_presence.entered_serve
        assert registry._active[emp.employee_id].handler is conn_2
        assert not conn_2.is_evicted and not conn_2.is_closed
        assert ws_0.closes == [(4409, "session_replaced")]
        assert ws_1.closes == [(4409, "session_replaced")]
        assert ws_2.closes == []
    finally:
        release_0.set()
        release_1.set()
        fake_presence.release_all()
        for t in (task_0, task_1, task_2):
            if t is not None and not t.done():
                t.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await t


@pytest.mark.asyncio
async def test_b1b_stale_early_auth_ws_does_not_evict_active_device() -> None:
    """B1(b)：早期已过鉴权的失效 hash_A WS 进入 activate_connection 时不得踢出在线设备 B，并以 4409 关闭且不进入 serve()。"""
    emp = _make_unit_employee("emp-t51-b1b")
    fake_presence = _FakePresenceRuntime()
    registry = VoiceBridgeRegistry(presence_runtime=fake_presence)  # type: ignore[arg-type]
    hash_a = "a" * 64
    hash_b = "b" * 64
    fake_auth = _FakeVoiceAuthService(
        emp,
        hash_by_header={"Bearer stale-a": hash_a},
        active_hashes={hash_b},
    )
    app = SimpleNamespace(
        state=SimpleNamespace(
            auth_service=fake_auth,
            voice_registry=registry,
            employee_repo=_FakeEmployeeRepo(emp),
            agent_manager=SimpleNamespace(),
            relay_service=SimpleNamespace(),
            settings=SimpleNamespace(wisp=_make_unit_policy()),
            client_event_hub=None,
        )
    )

    transport_b = _BlockingFakeTransport()
    conn_b = WispVoiceHandler(
        employee=emp,
        agent_manager=SimpleNamespace(),  # type: ignore[arg-type]
        employee_repo=_FakeEmployeeRepo(emp),  # type: ignore[arg-type]
        relay_service=SimpleNamespace(),  # type: ignore[arg-type]
        policy=_make_unit_policy(),
    )
    activated_b = await registry.activate_connection(
        emp.employee_id,
        conn_b,
        websocket=SimpleNamespace(),
        session_hash=hash_b,
        transport=transport_b,
    )
    assert activated_b is True

    ws_a = _FakeVoiceWebSocket(app, headers={"authorization": "Bearer stale-a"})
    await voice_websocket(ws_a)  # type: ignore[arg-type]

    assert (emp.employee_id, hash_a) in fake_auth.active_checks
    assert ws_a.closes == [(4409, "session_replaced")]
    assert fake_presence.entered_serve == []
    assert registry._active[emp.employee_id].handler is conn_b
    assert not conn_b.is_evicted and not conn_b.is_closed
    assert transport_b.closes == []


@pytest.mark.asyncio
async def test_b2a_login_eviction_concurrency_and_paused_login_safety(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """B2(a)：Login 1 卡在慢 WS_0 close 时 SSE_0 仍立即被踢且 Login 1 完成后不误踢 SSE_2；Login 1 暂停在 SSE 踢出前时恢复后不误踢 SSE_2 与 WS_2。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-b2a",
        display_name="并发踢出测试",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path,
            voice_enabled=False,
            pin_max_attempts=20,
        ),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with _run_uvicorn_same_loop(app) as port:
        base_http = f"http://127.0.0.1:{port}{_API}"
        async with httpx.AsyncClient(timeout=5.0) as http:
            # --- 子场景 1：Login 1 阻塞于慢 WS_0 close 屏障 ---
            login_0 = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            assert login_0.status_code == 200
            token_0 = login_0.json()["token"]
            hash_0 = _sha256_hex(token_0)

            sse0_ready = asyncio.Event()
            sse0_task = asyncio.create_task(
                _collect_sse_until_end(
                    http,
                    f"{base_http}/events/stream",
                    {"Authorization": f"Bearer {token_0}"},
                    sse0_ready,
                )
            )
            await asyncio.wait_for(sse0_ready.wait(), timeout=3.0)

            ws0_close_started = asyncio.Event()
            release_ws0 = asyncio.Event()
            ws0_transport = _BlockingFakeTransport(
                close_started=ws0_close_started,
                close_release=release_ws0,
            )
            ws0_handler = WispVoiceHandler(
                employee=emp,
                agent_manager=app.state.agent_manager,
                employee_repo=app.state.employee_repo,
                relay_service=app.state.relay_service,
                policy=app.state.settings.wisp,
            )
            app.state.voice_registry.register(
                emp.employee_id,
                ws0_handler,
                session_hash=hash_0,
                transport=ws0_transport,
            )

            login_1_task = asyncio.create_task(
                http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            )
            sse2_task: asyncio.Task[tuple[int, str]] | None = None
            sse0b_task: asyncio.Task[tuple[int, str]] | None = None
            login_1b_task: asyncio.Task[httpx.Response] | None = None
            sse2b_task: asyncio.Task[tuple[int, str]] | None = None
            orig_create_session = app.state.auth_service.create_session
            release_login1 = asyncio.Event()
            try:
                await asyncio.wait_for(ws0_close_started.wait(), timeout=3.0)
                assert not login_1_task.done()

                # 在释放 WS_0 close 屏障前，SSE_0 必须已被立即踢出并结束流。
                sse0_status, sse0_raw = await asyncio.wait_for(sse0_task, timeout=3.0)
                assert sse0_status == 200
                sse0_events = _parse_sse_events(sse0_raw)
                assert [name for name, _ in sse0_events] == ["ready", "session.replaced"]
                assert sse0_events[1][1] == {"reason": "session_replaced"}
                assert token_0 not in sse0_raw and hash_0 not in sse0_raw

                # WS_0 仍阻塞时 Login 2 必须顺畅完成并打开 SSE_2。
                login_2 = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
                assert login_2.status_code == 200
                token_2 = login_2.json()["token"]
                hash_2 = _sha256_hex(token_2)
                sse2_ready = asyncio.Event()
                sse2_task = asyncio.create_task(
                    _collect_sse_until_end(
                        http,
                        f"{base_http}/events/stream",
                        {"Authorization": f"Bearer {token_2}"},
                        sse2_ready,
                    )
                )
                await asyncio.wait_for(sse2_ready.wait(), timeout=3.0)

                # 释放 WS_0 屏障并让 Login 1 完成，SSE_2 必须保持打开不被误踢。
                release_ws0.set()
                login_1 = await asyncio.wait_for(login_1_task, timeout=3.0)
                assert login_1.status_code == 200
                token_1 = login_1.json()["token"]
                hash_1 = _sha256_hex(token_1)
                await asyncio.sleep(0.05)

                assert ws0_transport.closes == [(4409, "session_replaced")]
                assert not sse2_task.done()
                assert (await http.get(f"{base_http}/me", headers={"Authorization": f"Bearer {token_2}"})).status_code == 200

                # 主动退出设备 2，确认 SSE_2 此前始终在线且收尾事件为 logged_out。
                assert (await http.post(f"{base_http}/auth/logout", headers={"Authorization": f"Bearer {token_2}"})).status_code == 200
                sse2_status, sse2_raw = await asyncio.wait_for(sse2_task, timeout=3.0)
                assert sse2_status == 200
                sse2_events = _parse_sse_events(sse2_raw)
                assert [name for name, _ in sse2_events] == ["ready", "session.replaced"]
                assert sse2_events[1][1] == {"reason": "logged_out"}
                for secret in (token_0, token_1, token_2, hash_0, hash_1, hash_2):
                    assert secret not in sse2_raw

                # --- 子场景 2：Login 1 暂停在 SSE 踢出之前，Login 2 完成并建立 SSE_2 与 WS_2 ---
                login_0b = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
                assert login_0b.status_code == 200
                token_0b = login_0b.json()["token"]
                sse0b_ready = asyncio.Event()
                sse0b_task = asyncio.create_task(
                    _collect_sse_until_end(
                        http,
                        f"{base_http}/events/stream",
                        {"Authorization": f"Bearer {token_0b}"},
                        sse0b_ready,
                    )
                )
                await asyncio.wait_for(sse0b_ready.wait(), timeout=3.0)

                login1_paused = asyncio.Event()
                paused_once = False

                async def _paused_create_session(*args: Any, **kwargs: Any) -> Any:
                    nonlocal paused_once
                    res = await orig_create_session(*args, **kwargs)
                    if not paused_once:
                        paused_once = True
                        login1_paused.set()
                        await release_login1.wait()
                    return res

                app.state.auth_service.create_session = _paused_create_session
                login_1b_task = asyncio.create_task(
                    http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
                )
                await asyncio.wait_for(login1_paused.wait(), timeout=3.0)

                login_2b = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
                assert login_2b.status_code == 200
                token_2b = login_2b.json()["token"]
                hash_2b = _sha256_hex(token_2b)

                sse0b_status, sse0b_raw = await asyncio.wait_for(sse0b_task, timeout=3.0)
                assert sse0b_status == 200
                assert [name for name, _ in _parse_sse_events(sse0b_raw)] == ["ready", "session.replaced"]

                sse2b_ready = asyncio.Event()
                sse2b_task = asyncio.create_task(
                    _collect_sse_until_end(
                        http,
                        f"{base_http}/events/stream",
                        {"Authorization": f"Bearer {token_2b}"},
                        sse2b_ready,
                    )
                )
                await asyncio.wait_for(sse2b_ready.wait(), timeout=3.0)

                ws2b_transport = _BlockingFakeTransport()
                ws2b_handler = WispVoiceHandler(
                    employee=emp,
                    agent_manager=app.state.agent_manager,
                    employee_repo=app.state.employee_repo,
                    relay_service=app.state.relay_service,
                    policy=app.state.settings.wisp,
                )
                app.state.voice_registry.register(
                    emp.employee_id,
                    ws2b_handler,
                    session_hash=hash_2b,
                    transport=ws2b_transport,
                )

                release_login1.set()
                login_1b = await asyncio.wait_for(login_1b_task, timeout=3.0)
                assert login_1b.status_code == 200
                await asyncio.sleep(0.05)

                assert not sse2b_task.done()
                assert emp.employee_id in app.state.voice_registry._active
                assert app.state.voice_registry._active[emp.employee_id].handler is ws2b_handler
                assert app.state.voice_registry._active[emp.employee_id].session_hash == hash_2b
                assert not ws2b_handler.is_evicted
                assert ws2b_transport.closes == []

                assert (await http.post(f"{base_http}/auth/logout", headers={"Authorization": f"Bearer {token_2b}"})).status_code == 200
                sse2b_status, sse2b_raw = await asyncio.wait_for(sse2b_task, timeout=3.0)
                assert sse2b_status == 200
                sse2b_events = _parse_sse_events(sse2b_raw)
                assert [name for name, _ in sse2b_events] == ["ready", "session.replaced"]
                assert sse2b_events[1][1] == {"reason": "logged_out"}
                assert token_2b not in sse2b_raw and hash_2b not in sse2b_raw
            finally:
                app.state.auth_service.create_session = orig_create_session
                release_ws0.set()
                release_login1.set()
                for t in (sse0_task, login_1_task, sse2_task, sse0b_task, login_1b_task, sse2b_task):
                    if t is not None and not t.done():
                        t.cancel()
                        with suppress(asyncio.CancelledError, Exception):
                            await t


@pytest.mark.asyncio
@pytest.mark.parametrize("active_return", [True, False])
async def test_b2b_sse_pre_ready_eviction_race(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
    active_return: bool,
) -> None:
    """B2(b)：GET /events/stream 在发送 ready 前复查活跃状态期间触发 logged_out 踢出，无论返回 True/False 都只发一次 session.replaced(logged_out) 后立即 EOF。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id=f"emp-t51-b2b-{int(active_return)}",
        display_name="SSE预检竞态",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=False),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            login_resp = await _login_pin_async(client)
            assert login_resp.status_code == 200
            token = login_resp.json()["token"]
            session_hash = _sha256_hex(token)

            calls = 0
            orig_check = app.state.auth_service.is_session_hash_active

            async def _race_check(*, employee_id: str, session_hash: str) -> bool:
                nonlocal calls
                calls += 1
                app.state.client_event_hub.evict_sessions(
                    employee_id,
                    only_session_hash=session_hash,
                    reason="logged_out",
                )
                return active_return

            app.state.auth_service.is_session_hash_active = _race_check
            try:
                async with client.stream(
                    "GET",
                    f"{_API}/events/stream",
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=3.0,
                ) as resp:
                    raw = (await resp.aread()).decode("utf-8")
                    status = resp.status_code
            finally:
                app.state.auth_service.is_session_hash_active = orig_check

            assert calls == 1
            assert status == 200
            assert "event: ready" not in raw
            assert _parse_sse_events(raw) == [("session.replaced", {"reason": "logged_out"})]
            assert token not in raw and session_hash not in raw


@pytest.mark.asyncio
async def test_b3_real_uvicorn_ws_4401_ticket_cases_and_unauth_403(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """B3(a)/(b)：真实 Uvicorn loopback 上被替换、未绑定 session_hash 与摘要不匹配的票据均以 WS 4401 关闭（回显 wisp.v1、零 hello 帧、无泄密）；无凭据仍返回 HTTP 403。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-b3",
        display_name="真实WS4401测试",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with _run_uvicorn_same_loop(app) as port:
        base_http = f"http://127.0.0.1:{port}{_API}"
        base_ws = f"ws://127.0.0.1:{port}{_API}/voice/ws"
        async with httpx.AsyncClient(timeout=5.0) as http:
            login_a = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            assert login_a.status_code == 200
            token_a = login_a.json()["token"]
            hash_a = _sha256_hex(token_a)

            t_resp = await http.post(
                f"{base_http}/voice/ticket",
                headers={"Authorization": f"Bearer {token_a}"},
            )
            assert t_resp.status_code == 200
            ticket_replaced = t_resp.json()["ticket"]

            login_b = await http.post(f"{base_http}/auth/login", json={"provider": "web_pin", "payload": {"pin": _PIN}})
            assert login_b.status_code == 200
            token_b = login_b.json()["token"]
            hash_b = _sha256_hex(token_b)

            ticket_store = RedisWebSocketTicketStore(isolated_redis, ttl_seconds=30)
            ticket_unbound, _ = await ticket_store.issue(
                employee_id=emp.employee_id,
                auth_subject=emp.auth_subject,
                provider="web_pin",
                session_hash=None,
            )
            mismatch_hash = "0" * 64
            ticket_mismatch, _ = await ticket_store.issue(
                employee_id=emp.employee_id,
                auth_subject=emp.auth_subject,
                provider="web_pin",
                session_hash=mismatch_hash,
            )

            for ticket in (ticket_replaced, ticket_unbound, ticket_mismatch):
                async with ws_connect(
                    base_ws,
                    subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}"],
                ) as ws:
                    assert ws.subprotocol == WS_APP_SUBPROTOCOL
                    with pytest.raises(ConnectionClosed) as exc_close:
                        await asyncio.wait_for(ws.recv(), timeout=3.0)
                    assert exc_close.value.rcvd is not None
                    assert exc_close.value.rcvd.code == 4401
                    reason = exc_close.value.rcvd.reason
                    assert reason == "unauthorized"
                    for secret in (
                        ticket,
                        token_a,
                        token_b,
                        hash_a,
                        hash_b,
                        mismatch_hash,
                        "session_hash",
                    ):
                        assert secret not in reason

            # B3(b)：无 Authorization 头也无票据子协议时仍在握手阶段拒绝为 HTTP 403。
            with pytest.raises(InvalidStatus) as exc_unauth:
                async with ws_connect(base_ws):
                    pass
            assert exc_unauth.value.response.status_code == 403


@pytest.mark.asyncio
async def test_b4_3_evicted_submit_surface_followup_retires_without_streaming() -> None:
    """B4.3：submit_surface_followup 等待 submit_user_message 期间被踢出时，仅 retire 一次且不调用 add/done、不派生后台播报任务。"""
    emp = _make_unit_employee("emp-t51-b43")
    fake_task = SimpleNamespace(id="task-b43")

    class _TrackingMessage:
        def __init__(self) -> None:
            self.message_id = "msg-b43"
            self.add_calls = 0
            self.done_calls = 0
            self.retire_calls = 0

        def add(self, text: str) -> None:
            _ = text
            self.add_calls += 1

        def done(self) -> None:
            self.done_calls += 1

        def retire(self) -> None:
            self.retire_calls += 1

    fake_msg = _TrackingMessage()

    class _FakeSession:
        def __init__(self) -> None:
            self.why = None
            self.ended = asyncio.Event()

        def open_message(self) -> _TrackingMessage:
            return fake_msg

    handler: WispVoiceHandler | None = None

    class _EvictingAgentManager:
        async def submit_user_message(self, *args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            assert handler is not None
            handler.mark_evicted()
            return fake_task

    handler = WispVoiceHandler(
        employee=emp,
        agent_manager=_EvictingAgentManager(),  # type: ignore[arg-type]
        employee_repo=_FakeEmployeeRepo(emp),  # type: ignore[arg-type]
        relay_service=SimpleNamespace(),  # type: ignore[arg-type]
        policy=_make_unit_policy(),
    )
    handler._bind_session(_FakeSession())  # type: ignore[arg-type]

    returned = await handler.submit_surface_followup(emp, message="继续处理")
    await asyncio.sleep(0)

    assert returned is fake_task
    assert fake_msg.retire_calls == 1
    assert fake_msg.add_calls == 0
    assert fake_msg.done_calls == 0
    assert handler._playing_message_id is None
    assert len(handler._followup_tasks) == 0


@pytest.mark.asyncio
async def test_rw2_delayed_already_read_active_hash_does_not_evict_newer_sse(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """RW2-1：Login 1 读取 hash_1 后延迟返回期间，Login 2 完成并订阅 latest(hash_2)；Login 1 恢复后 SSE_0 已及时被踢且 latest 始终在线并可正常收事件及 logout。"""
    emp, _, _, _ = await provision_pin(
        isolated_mysql,
        secret_key=_SECRET,
        employee_id="emp-t51-rw2-sse",
        display_name="延迟复查SSE测试",
        pin=_PIN,
        one_time=False,
    )
    app = create_app(
        settings=_make_settings(
            isolated_mysql,
            isolated_redis,
            tmp_path,
            voice_enabled=False,
            pin_max_attempts=20,
        ),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with app.router.lifespan_context(app):
        hub = app.state.client_event_hub
        orig_get_active = app.state.auth_service.get_active_session_hash
        read_hash_1_paused = asyncio.Event()
        release_hash_1 = asyncio.Event()
        captured_hashes: list[str | None] = []
        paused_once = False

        async def _delayed_get_active(employee_id: str) -> str | None:
            nonlocal paused_once
            val = await orig_get_active(employee_id)
            if not paused_once and val is not None and val != hash_0:
                paused_once = True
                captured_hashes.append(val)
                read_hash_1_paused.set()
                await release_hash_1.wait()
            return val

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            login_0 = await _login_pin_async(client)
            assert login_0.status_code == 200
            hash_0 = _sha256_hex(login_0.json()["token"])

            async with hub.subscribe(emp.employee_id, session_hash=hash_0) as sse_0:
                app.state.auth_service.get_active_session_hash = _delayed_get_active
                login_1_task = asyncio.create_task(_login_pin_async(client))
                try:
                    await asyncio.wait_for(read_hash_1_paused.wait(), timeout=3.0)
                    assert len(captured_hashes) == 1 and captured_hashes[0] != hash_0

                    # Login 1 已读取 hash_1 但尚未返回时，Login 2 正常完成并立刻踢掉 SSE_0。
                    login_2 = await _login_pin_async(client)
                    assert login_2.status_code == 200
                    token_2 = login_2.json()["token"]
                    hash_2 = _sha256_hex(token_2)

                    assert sse_0.evicted_reason == "session_replaced"
                    assert sse_0.queue not in hub._states[emp.employee_id].subscribers
                    sse_0_items = []
                    while not sse_0.queue.empty():
                        sse_0_items.append(sse_0.queue.get_nowait())
                    assert sse_0_items == [("session.replaced", {"reason": "session_replaced"}), None]

                    async with hub.subscribe(emp.employee_id, session_hash=hash_2) as latest:
                        assert latest.evicted_reason is None
                        assert latest.queue in hub._states[emp.employee_id].subscribers

                        # 释放 Login 1 延迟返回的旧 hash_1，latest 不得被误踢。
                        release_hash_1.set()
                        login_1 = await asyncio.wait_for(login_1_task, timeout=3.0)
                        assert login_1.status_code == 200
                        hash_1 = _sha256_hex(login_1.json()["token"])
                        assert captured_hashes == [hash_1]
                        assert hash_1 != hash_0 and hash_1 != hash_2

                        assert latest.evicted_reason is None
                        assert latest.queue in hub._states[emp.employee_id].subscribers
                        assert latest.queue.empty()

                        # 确认 latest 仍可接收实时事件，且随后 logout 干净以 logged_out 结束。
                        hub.publish_progress(
                            emp.employee_id,
                            task_id="task-rw2-live",
                            channel="text",
                            progress_type="thinking",
                            message="在线校验",
                            active=True,
                        )
                        assert latest.queue.get_nowait() == (
                            "progress",
                            {
                                "task_id": "task-rw2-live",
                                "channel": "text",
                                "type": "thinking",
                                "message": "在线校验",
                                "active": True,
                            },
                        )

                        logout_2 = await client.post(
                            f"{_API}/auth/logout",
                            headers={"Authorization": f"Bearer {token_2}"},
                        )
                        assert logout_2.status_code == 200
                        assert latest.evicted_reason == "logged_out"
                        assert latest.queue not in hub._states[emp.employee_id].subscribers
                        latest_items = []
                        while not latest.queue.empty():
                            latest_items.append(latest.queue.get_nowait())
                        assert latest_items == [("session.replaced", {"reason": "logged_out"}), None]
                finally:
                    app.state.auth_service.get_active_session_hash = orig_get_active
                    release_hash_1.set()
                    if not login_1_task.done():
                        login_1_task.cancel()
                        with suppress(asyncio.CancelledError, Exception):
                            await login_1_task


@pytest.mark.asyncio
@pytest.mark.parametrize("second_check_result", [True, False])
async def test_rw2_activate_connection_second_check_race_same_session_tab(
    second_check_result: bool,
) -> None:
    """RW2-2：conn_2 在 activate_connection 第二次 is_session_active 处暂停期间同会话 conn_3 激活；无论第二次复查返回 True/False，conn_2 返回 False 且绝不进入 serve()，conn_3 始终在线不被误踢。"""
    emp = _make_unit_employee(f"emp-t51-rw2-voice-{int(second_check_result)}")
    same_hash = "d" * 64
    fake_presence = _FakePresenceRuntime()
    registry = VoiceBridgeRegistry(presence_runtime=fake_presence)  # type: ignore[arg-type]

    second_check_paused = asyncio.Event()
    release_second_check = asyncio.Event()
    check_calls = 0

    class _PausedSecondCheckAuthService(_FakeVoiceAuthService):
        async def is_session_hash_active(self, *, employee_id: str, session_hash: str) -> bool:
            nonlocal check_calls
            self.active_checks.append((employee_id, session_hash))
            check_calls += 1
            # 调用顺序：1=conn_1 首次，2=conn_2 首次，3=conn_2 二次（暂停），4=conn_3 首次，5=conn_3 二次。
            if check_calls == 3:
                second_check_paused.set()
                await release_second_check.wait()
                return second_check_result
            return session_hash in self._active_hashes

    fake_auth = _PausedSecondCheckAuthService(
        emp,
        hash_by_header={
            "Bearer t1": same_hash,
            "Bearer t2": same_hash,
            "Bearer t3": same_hash,
        },
        active_hashes={same_hash},
    )

    activate_results: dict[WispVoiceHandler, bool] = {}
    orig_activate = registry.activate_connection

    async def _recording_activate(
        employee_id: str,
        handler: WispVoiceHandler,
        **kwargs: Any,
    ) -> bool:
        result = await orig_activate(employee_id, handler, **kwargs)
        activate_results[handler] = result
        return result

    registry.activate_connection = _recording_activate  # type: ignore[method-assign]

    app = SimpleNamespace(
        state=SimpleNamespace(
            auth_service=fake_auth,
            voice_registry=registry,
            employee_repo=_FakeEmployeeRepo(emp),
            agent_manager=SimpleNamespace(),
            relay_service=SimpleNamespace(),
            settings=SimpleNamespace(wisp=_make_unit_policy()),
            client_event_hub=None,
        )
    )

    ws_1 = _FakeVoiceWebSocket(app, headers={"authorization": "Bearer t1"})
    ws_2 = _FakeVoiceWebSocket(app, headers={"authorization": "Bearer t2"})
    ws_3 = _FakeVoiceWebSocket(app, headers={"authorization": "Bearer t3"})

    task_1 = asyncio.create_task(voice_websocket(ws_1))  # type: ignore[arg-type]
    task_2: asyncio.Task[None] | None = None
    task_3: asyncio.Task[None] | None = None
    try:
        await _wait_until(lambda: len(fake_presence.entered_serve) == 1)
        conn_1 = registry._active[emp.employee_id].handler
        assert activate_results[conn_1] is True

        # conn_2 摘除并关闭 conn_1，通过第一次 is_current 后暂停在第二次 await is_session_active()。
        task_2 = asyncio.create_task(voice_websocket(ws_2))  # type: ignore[arg-type]
        await asyncio.wait_for(second_check_paused.wait(), timeout=3.0)
        conn_2 = registry._active[emp.employee_id].handler
        assert conn_2 is not conn_1
        assert conn_1.is_evicted is True
        assert ws_1.closes == [(4409, "session_replaced")]
        assert conn_2 not in fake_presence.entered_serve

        # 释放已 evicted 的 conn_1 serve() 并启动同会话第三个标签页 conn_3。
        fake_presence.release(conn_1)
        await asyncio.wait_for(task_1, timeout=3.0)

        task_3 = asyncio.create_task(voice_websocket(ws_3))  # type: ignore[arg-type]
        await _wait_until(lambda: len(fake_presence.entered_serve) == 2)
        conn_3 = registry._active[emp.employee_id].handler
        assert conn_3 is not conn_2 and conn_3 is not conn_1
        assert activate_results[conn_3] is True
        assert conn_2.is_evicted is True

        # 释放 conn_2 的第二次 is_session_active()（分别覆盖返回 True 与 False）。
        release_second_check.set()
        await asyncio.wait_for(task_2, timeout=3.0)

        assert check_calls == 5
        assert activate_results[conn_2] is False
        assert activate_results[conn_3] is True
        assert conn_2 not in fake_presence.entered_serve
        assert fake_presence.entered_serve == [conn_1, conn_3]
        assert [h for h in fake_presence.entered_serve if not h.is_closed and not h.is_evicted] == [conn_3]
        assert conn_2.is_evicted is True and conn_2.is_closed is True
        assert registry._active[emp.employee_id].handler is conn_3
        assert registry._active[emp.employee_id].session_hash == same_hash
        assert not conn_3.is_evicted and not conn_3.is_closed
        assert ws_3.closes == []
        assert not task_3.done()
    finally:
        release_second_check.set()
        fake_presence.release_all()
        for t in (task_1, task_2, task_3):
            if t is not None and not t.done():
                t.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await t
