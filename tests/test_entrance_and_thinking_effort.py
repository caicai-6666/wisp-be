"""T-031/T-047 离线回归：Entrance 通行证模型/语音/hy-memory 装配、日志脱敏与无状态四档 thinking_effort 全链路。"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

import pytest
from agent_core import ENTRANCE_PROFILE, GenerationSettings, OpenAIChatClient, OpenAIChatSettings
from agent_core.hy_memory.redaction import HyMemoryLogRedactionFilter
from fastapi.testclient import TestClient
from presence.providers.silero import SileroVADDriver
from starlette.websockets import WebSocketDisconnect

from app.agent.hy_memory import build_hy_memory_engine
from app.agent.models import build_agent_models
from app.config import Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.voice import VoiceSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.model import map_thinking_effort_to_agent_core
from app.repository.employee import EmployeeRepository
from app.service.auth import RedisSessionStore, WS_APP_SUBPROTOCOL, WS_TICKET_SUBPROTOCOL_PREFIX
from app.service.voice import build_presence_runtime
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
)

_API = "/artisan-engine/wisp/api"
_SECRET = "t031-thinking-effort-test-secret-32b"


def _write_fake_pass_file(path: Path, *, host: str, key: str) -> Path:
    path.write_text(
        f"ENTRANCE_ADDRESS=https://{host}\nENTRANCE_PASS={key}\n",
        encoding="utf-8",
    )
    os.chmod(path, 0o600)
    return path


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
    *,
    voice_enabled: bool = True,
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
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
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


def _make_entrance_payload_client() -> OpenAIChatClient:
    return OpenAIChatClient(
        OpenAIChatSettings(
            base_url="https://entrance-unit.example.invalid",
            model="deepseek-flash",
            api_key="aep_" + ("K" * 43),
            profile=ENTRANCE_PROFILE,
            context_window_tokens=1_000_000,
        )
    )


def test_build_agent_models_entrance_pass_and_payload_stripping(tmp_path: Path) -> None:
    """验证通行证内存加载、1M/16K 透传、gateway_counter 装配及 Entrance 四档映射（none 关闭思考，其余三档开启思考且剥离 reasoning_effort）。"""
    fake_host = "entrance-unit.example.invalid"
    fake_key = "aep_" + ("K" * 43)
    pass_file = _write_fake_pass_file(tmp_path / "pass", host=fake_host, key=fake_key)

    llm_cfg = LLMSettings(
        entrance_pass_file=str(pass_file),
        model_name="deepseek-flash",
        profile="entrance",
        token_counter_mode="gateway",
        context_window_tokens=1_000_000,
        max_completion_tokens=16000,
    )
    models = build_agent_models(llm_cfg)
    assert models is not None
    assert models.embedding is None
    assert isinstance(models.daily, OpenAIChatClient)
    assert models.daily.settings.context_window_tokens == 1_000_000
    assert models.daily.settings.generation.max_completion_tokens == 16000
    assert models.daily.settings.model == "deepseek-flash"
    assert str(models.daily.settings.base_url).startswith(f"https://{fake_host}")
    assert models.daily.settings.api_key.get_secret_value() == fake_key

    # 校验四档映射到 agent-core 后，发往 Entrance 网关的请求体精确传递 enable_thinking 并剥离 reasoning_effort / max_tokens。
    expected_map = {
        "none": ("none", False),
        "low": ("low", True),
        "medium": ("medium", True),
        "high": ("xhigh", True),
    }
    for level, (mapped, expect_thinking) in expected_map.items():
        assert map_thinking_effort_to_agent_core(level) == mapped  # type: ignore[arg-type]
        payload, _, _ = models.daily.build_request_payload(
            messages=[{"role": "user", "content": "hi"}],
            generation=GenerationSettings(
                enable_thinking=expect_thinking,
                reasoning_effort=mapped if expect_thinking else "low",  # type: ignore[arg-type]
                max_completion_tokens=16000,
            ),
            stream=True,
        )
        assert payload["model"] == "deepseek-flash"
        assert payload["max_completion_tokens"] == 16000
        assert payload["enable_thinking"] is expect_thinking
        assert "reasoning_effort" not in payload
        assert "max_tokens" not in payload


@pytest.mark.asyncio
async def test_chat_stream_thinking_effort_default_mapping_and_invalid_422(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """文字 SSE：缺省 none（enable_thinking=False）、显式 none 关闭思考、low/medium/high 映射 low/medium/xhigh 且开启思考、非法 ultra/off 返回脱敏 422。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-te-chat",
        display_name="思考测试员",
        auth_subject="sub-te-chat",
        wisp_tree_id="tree-te-chat",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    token, *_ = await sessions.create(
        employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin"
    )
    chat = FakeChatProvider()
    entrance_client = _make_entrance_payload_client()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=False),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    with TestClient(app) as client:
        headers = {"Authorization": f"Bearer {token}"}
        cases = [
            ({"message": "默认档"}, False, "low"),
            ({"message": "关闭思考", "thinking_effort": "none"}, False, "low"),
            ({"message": "低档", "thinking_effort": "low"}, True, "low"),
            ({"message": "中档", "thinking_effort": "medium"}, True, "medium"),
            ({"message": "高档", "thinking_effort": "high"}, True, "xhigh"),
        ]
        for idx, (body, expect_thinking, expected_effort) in enumerate(cases):
            chat.enqueue(make_finish_completion(f"reply-{idx}"))
            with client.stream("POST", f"{_API}/chat/stream", headers=headers, json=body) as resp:
                assert resp.status_code == 200
                text = "".join(resp.iter_text())
                assert "task.completed" in text
            gen = chat.calls[idx]["generation"]
            assert gen is not None
            assert gen.enable_thinking is expect_thinking
            assert gen.reasoning_effort == expected_effort
            assert gen.max_completion_tokens == 16000
            payload, _, _ = entrance_client.build_request_payload(
                messages=[{"role": "user", "content": "hi"}],
                generation=gen,
                stream=True,
            )
            assert payload["enable_thinking"] is expect_thinking
            assert "reasoning_effort" not in payload

        for invalid_effort in ("ultra", "off"):
            bad = client.post(
                f"{_API}/chat/stream",
                headers=headers,
                json={"message": "非法档位", "thinking_effort": invalid_effort},
            )
            assert bad.status_code == 422
            assert invalid_effort not in bad.text
            assert bad.json()["code"] == "invalid_request"

        # /me 响应契约不含 thinking_effort，亦不含已下线的头像字段。
        me = client.get(f"{_API}/me", headers=headers)
        assert me.status_code == 200
        assert "thinking_effort" not in me.json()
        assert set(me.json().keys()) == {
            "employee_id",
            "display_name",
            "department",
            "title",
            "voice_dnd",
            "auth_provider",
        }


@pytest.mark.asyncio
async def test_voice_ticket_query_patch_thinking_effort_lifecycle(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """语音通道：空 body 与 {} 默认 none、票据优先压过 query、Bearer query、非法 query 4400 与通话中 PATCH 四档即时生效。"""
    from presence import Turn

    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-te-voice",
        display_name="语音思考测试员",
        auth_subject="sub-te-voice",
        wisp_tree_id="tree-te-voice",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    token, *_ = await sessions.create(
        employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin"
    )
    chat = FakeChatProvider()
    entrance_client = _make_entrance_payload_client()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    with TestClient(app) as client:
        headers = {"Authorization": f"Bearer {token}"}

        # 1. 无活跃会话时 PATCH /voice/thinking-effort 幂等返回 active_session_updated=False。
        p_idle = client.patch(
            f"{_API}/voice/thinking-effort",
            headers=headers,
            json={"thinking_effort": "high"},
        )
        assert p_idle.status_code == 200
        assert p_idle.json() == {"thinking_effort": "high", "active_session_updated": False}

        # 2. POST /voice/ticket 兼容无 body 与空 {}（默认 none，实际请求关闭思考）。
        t_empty = client.post(f"{_API}/voice/ticket", headers=headers)
        assert t_empty.status_code == 200
        ticket_empty = t_empty.json()["ticket"]
        with client.websocket_connect(
            f"{_API}/voice/ws",
            subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_empty}"],
        ) as ws:
            _ = json.loads(ws.receive_text())  # hello
            ws.send_text(json.dumps({"type": "begin"}))
            _ = json.loads(ws.receive_text())  # welcome
            handler = app.state.voice_registry._active[alice.employee_id][1]
            assert handler.thinking_effort == "none"

            call_idx = len(chat.calls)
            chat.enqueue(make_finish_completion("语音默认关闭思考回复。"))
            session = app.state.voice_registry._active[alice.employee_id][0]
            assert session is not None
            assert client.portal is not None
            client.portal.call(
                handler.on_turn,
                session,
                Turn(text="默认档测试", language="zh", began=0.0, ended=1.0),
            )
            assert len(chat.calls) == call_idx + 1
            gen_default = chat.calls[call_idx]["generation"]
            assert gen_default is not None
            assert gen_default.enable_thinking is False
            payload_default, _, _ = entrance_client.build_request_payload(
                messages=[{"role": "user", "content": "hi"}],
                generation=gen_default,
                stream=True,
            )
            assert payload_default["enable_thinking"] is False
            assert "reasoning_effort" not in payload_default
            ws.send_text(json.dumps({"type": "stop"}))

        t_brace = client.post(f"{_API}/voice/ticket", headers=headers, json={})
        assert t_brace.status_code == 200
        ticket_brace = t_brace.json()["ticket"]
        with client.websocket_connect(
            f"{_API}/voice/ws",
            subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_brace}"],
        ) as ws:
            _ = json.loads(ws.receive_text())  # hello
            ws.send_text(json.dumps({"type": "begin"}))
            _ = json.loads(ws.receive_text())  # welcome
            handler = app.state.voice_registry._active[alice.employee_id][1]
            assert handler.thinking_effort == "none"
            ws.send_text(json.dumps({"type": "stop"}))

        # 3. 票据携带 high 压过 ?thinking_effort=none；通话中 PATCH 在 medium / high / none 之间实时生效；非法值 422。
        t_high = client.post(
            f"{_API}/voice/ticket",
            headers=headers,
            json={"thinking_effort": "high"},
        )
        assert t_high.status_code == 200
        ticket_high = t_high.json()["ticket"]
        with client.websocket_connect(
            f"{_API}/voice/ws?thinking_effort=none",
            subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_high}"],
        ) as ws:
            _ = json.loads(ws.receive_text())  # hello
            ws.send_text(json.dumps({"type": "begin"}))
            _ = json.loads(ws.receive_text())  # welcome
            handler = app.state.voice_registry._active[alice.employee_id][1]
            assert handler.thinking_effort == "high"

            p_live = client.patch(
                f"{_API}/voice/thinking-effort",
                headers=headers,
                json={"thinking_effort": "medium"},
            )
            assert p_live.status_code == 200
            assert p_live.json() == {"thinking_effort": "medium", "active_session_updated": True}
            assert handler.thinking_effort == "medium"

            # 通过 portal 在会话所在事件循环直接驱动 on_turn，严格断言当前内存档位 medium 传入模型。
            call_idx = len(chat.calls)
            chat.enqueue(make_finish_completion("语音中档回复。"))
            session = app.state.voice_registry._active[alice.employee_id][0]
            assert session is not None
            assert client.portal is not None
            client.portal.call(
                handler.on_turn,
                session,
                Turn(text="你好，帮我查一下", language="zh", began=1.0, ended=2.0),
            )
            assert len(chat.calls) == call_idx + 1
            gen = chat.calls[call_idx]["generation"]
            assert gen is not None
            assert gen.enable_thinking is True
            assert gen.reasoning_effort == "medium"

            # 再切换为 high，确认下一句即刻生效为 xhigh（且仍开启思考）。
            p_high = client.patch(
                f"{_API}/voice/thinking-effort",
                headers=headers,
                json={"thinking_effort": "high"},
            )
            assert p_high.status_code == 200
            assert p_high.json() == {"thinking_effort": "high", "active_session_updated": True}
            call_idx = len(chat.calls)
            chat.enqueue(make_finish_completion("语音高档回复。"))
            client.portal.call(
                handler.on_turn,
                session,
                Turn(text="再深入分析一下", language="zh", began=2.0, ended=3.0),
            )
            assert len(chat.calls) == call_idx + 1
            gen2 = chat.calls[call_idx]["generation"]
            assert gen2 is not None
            assert gen2.enable_thinking is True
            assert gen2.reasoning_effort == "xhigh"

            # 再切换回 none，确认下一句即刻关闭思考（enable_thinking=False）。
            p_none = client.patch(
                f"{_API}/voice/thinking-effort",
                headers=headers,
                json={"thinking_effort": "none"},
            )
            assert p_none.status_code == 200
            assert p_none.json() == {"thinking_effort": "none", "active_session_updated": True}
            assert handler.thinking_effort == "none"
            call_idx = len(chat.calls)
            chat.enqueue(make_finish_completion("语音无思考回复。"))
            client.portal.call(
                handler.on_turn,
                session,
                Turn(text="快速回答一下", language="zh", began=3.0, ended=4.0),
            )
            assert len(chat.calls) == call_idx + 1
            gen3 = chat.calls[call_idx]["generation"]
            assert gen3 is not None
            assert gen3.enable_thinking is False
            payload3, _, _ = entrance_client.build_request_payload(
                messages=[{"role": "user", "content": "hi"}],
                generation=gen3,
                stream=True,
            )
            assert payload3["enable_thinking"] is False
            assert "reasoning_effort" not in payload3

            # PATCH 非法档位返回脱敏 HTTP 422。
            for invalid_effort in ("ultra", "off"):
                p_bad = client.patch(
                    f"{_API}/voice/thinking-effort",
                    headers=headers,
                    json={"thinking_effort": invalid_effort},
                )
                assert p_bad.status_code == 422
                assert invalid_effort not in p_bad.text
                assert p_bad.json()["code"] == "invalid_request"
            ws.send_text(json.dumps({"type": "stop"}))

        # 3b. 票据携带 none 压过 URL query ?thinking_effort=high。
        t_none = client.post(
            f"{_API}/voice/ticket",
            headers=headers,
            json={"thinking_effort": "none"},
        )
        assert t_none.status_code == 200
        ticket_none = t_none.json()["ticket"]
        with client.websocket_connect(
            f"{_API}/voice/ws?thinking_effort=high",
            subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_none}"],
        ) as ws:
            _ = json.loads(ws.receive_text())  # hello
            ws.send_text(json.dumps({"type": "begin"}))
            _ = json.loads(ws.receive_text())  # welcome
            handler = app.state.voice_registry._active[alice.employee_id][1]
            assert handler.thinking_effort == "none"
            ws.send_text(json.dumps({"type": "stop"}))

        # 4. Bearer 直连：缺省 query 默认 none；none/medium 正常连接；ultra/off 关闭码 4400。
        for query, expected_effort in (
            ("", "none"),
            ("?thinking_effort=none", "none"),
            ("?thinking_effort=medium", "medium"),
        ):
            with client.websocket_connect(
                f"{_API}/voice/ws{query}",
                headers={"Authorization": f"Bearer {token}"},
            ) as ws:
                _ = json.loads(ws.receive_text())
                ws.send_text(json.dumps({"type": "begin"}))
                _ = json.loads(ws.receive_text())
                handler = app.state.voice_registry._active[alice.employee_id][1]
                assert handler.thinking_effort == expected_effort
                ws.send_text(json.dumps({"type": "stop"}))

        for invalid_effort in ("ultra", "off"):
            with client.websocket_connect(
                f"{_API}/voice/ws?thinking_effort={invalid_effort}",
                headers={"Authorization": f"Bearer {token}"},
            ) as ws:
                with pytest.raises(WebSocketDisconnect) as bad_q:
                    ws.receive_text()
            assert bad_q.value.code == 4400
            assert bad_q.value.reason == "invalid_thinking_effort"


@pytest.mark.asyncio
async def test_voice_ws_invalid_bearer_query_real_uvicorn_close_4400() -> None:
    """真实 Uvicorn 回环随机端口 + websockets 客户端核验：未鉴权 HTTP 403、鉴权后非法 query 握手成功并 close(4400)、票据优先忽略非法 query。"""
    import asyncio
    import socket
    import threading
    import time
    from types import SimpleNamespace

    import uvicorn
    from fastapi import FastAPI
    from presence import Presence, PresenceConfig, SlotConfig
    from websockets.asyncio.client import connect as ws_connect
    from websockets.exceptions import ConnectionClosed, InvalidStatus

    from app.model import EmployeeRecord
    from app.router.voice import router as voice_router
    from app.service.auth import AuthenticatedEmployee
    from app.service.errors import AuthenticationError
    from app.service.voice import VoiceBridgeRegistry

    emp = EmployeeRecord(
        employee_id="emp-uv-1",
        display_name="回环测试员",
        aliases=(),
        department="研发部",
        title="工程师",
        auth_subject="sub-uv-1",
        wisp_tree_id="tree-uv-1",
        voice_dnd=False,
        status="active",
        created_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc),
        updated_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc),
    )
    auth_emp = AuthenticatedEmployee(
        employee_id=emp.employee_id,
        auth_subject=emp.auth_subject,
        display_name=emp.display_name,
        department=emp.department,
        title=emp.title,
        wisp_tree_id=emp.wisp_tree_id,
        voice_dnd=False,
        auth_provider="web_pin",
    )

    class _StubAuth:
        async def authenticate_websocket(self, websocket):
            auth_h = websocket.headers.get("authorization")
            if auth_h == "Bearer valid-bearer":
                return auth_emp, None, None
            proto = websocket.headers.get("sec-websocket-protocol") or ""
            if f"{WS_TICKET_SUBPROTOCOL_PREFIX}valid-ticket" in proto:
                return auth_emp, WS_APP_SUBPROTOCOL, "high"
            raise AuthenticationError("missing_token", "unauthorized")

    class _StubEmpRepo:
        async def get_by_id(self, employee_id: str):
            return emp if employee_id == emp.employee_id else None

    fake_presence = Presence.from_config(
        PresenceConfig(
            asr=SlotConfig(provider="fake", options={}),
            tts=SlotConfig(provider="fake", options={}),
            vad=SlotConfig(provider="fake", options={}),
            max_concurrent_sessions=5,
            enable_quick_phrases=False,
        )
    )
    mini_app = FastAPI()
    mini_app.include_router(voice_router, prefix=_API)
    mini_app.state.auth_service = _StubAuth()
    mini_app.state.employee_repo = _StubEmpRepo()
    mini_app.state.voice_registry = VoiceBridgeRegistry(presence_runtime=fake_presence)
    mini_app.state.agent_manager = None
    mini_app.state.relay_service = None
    mini_app.state.settings = SimpleNamespace(wisp=WispPolicySettings())

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.listen(32)

    server = uvicorn.Server(uvicorn.Config(mini_app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=lambda: server.run(sockets=[sock]), daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert server.started

        ws_base = f"ws://127.0.0.1:{port}{_API}/voice/ws"

        # 1. 未鉴权连接仍在 accept 前拒绝（HTTP 403 InvalidStatus）。
        with pytest.raises(InvalidStatus) as unauth_exc:
            async with ws_connect(ws_base):
                pass
        assert unauth_exc.value.response.status_code == 403

        # 2. Bearer 鉴权成功 + 非法 query（ultra / off）：先完成 WS 握手（非 HTTP 403），随后收到 close(4400)。
        for invalid_effort in ("ultra", "off"):
            async with ws_connect(
                f"{ws_base}?thinking_effort={invalid_effort}",
                additional_headers={"Authorization": "Bearer valid-bearer"},
            ) as ws:
                with pytest.raises(ConnectionClosed) as close_exc:
                    await ws.recv()
            assert close_exc.value.rcvd is not None
            assert close_exc.value.rcvd.code == 4400
            assert close_exc.value.rcvd.reason == "invalid_thinking_effort"

        # 3. 票据携带 high + 非法 query ?thinking_effort=ultra：以票据为准，忽略非法 query 并正常握手。
        async with ws_connect(
            f"{ws_base}?thinking_effort=ultra",
            subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}valid-ticket"],  # type: ignore[list-item]
        ) as ws:
            assert ws.subprotocol == WS_APP_SUBPROTOCOL
            hello = json.loads(await ws.recv())
            assert hello["type"] == "hello"
            await ws.send(json.dumps({"type": "begin"}))
            welcome = json.loads(await ws.recv())
            assert welcome["type"] == "welcome"
            handler = mini_app.state.voice_registry._active[emp.employee_id][1]
            assert handler.thinking_effort == "high"
            await ws.send(json.dumps({"type": "stop"}))

        # 4. Bearer 直连 ?thinking_effort=none 与缺省 query 均可正常握手并生效为 none。
        for query in ("?thinking_effort=none", ""):
            async with ws_connect(
                f"{ws_base}{query}",
                additional_headers={"Authorization": "Bearer valid-bearer"},
            ) as ws:
                hello = json.loads(await ws.recv())
                assert hello["type"] == "hello"
                await ws.send(json.dumps({"type": "begin"}))
                welcome = json.loads(await ws.recv())
                assert welcome["type"] == "welcome"
                handler = mini_app.state.voice_registry._active[emp.employee_id][1]
                assert handler.thinking_effort == "none"
                await ws.send(json.dumps({"type": "stop"}))
    finally:
        await fake_presence.close()
        server.should_exit = True
        thread.join(timeout=5.0)
        sock.close()


@pytest.mark.asyncio
async def test_hy_memory_entrance_wiring_and_host_log_redaction(tmp_path: Path) -> None:
    """验证 hy-memory entrance 协议/通行证装配、embedding_send_dimensions=False 及宿主日志脱敏与卸载。"""
    fake_host = "hm-gateway-secret.example.invalid"
    fake_key = "aep_" + ("H" * 43)
    pass_file = _write_fake_pass_file(tmp_path / "hm-pass", host=fake_host, key=fake_key)

    captured_hy: list[str] = []
    captured_root: list[str] = []

    class _ListHandler(logging.Handler):
        def __init__(self, sink: list[str]) -> None:
            super().__init__(level=logging.INFO)
            self._sink = sink

        def emit(self, record: logging.LogRecord) -> None:
            self._sink.append(self.format(record))

    hy_logger = logging.getLogger("hy_memory")
    root_logger = logging.getLogger()
    hy_handler = _ListHandler(captured_hy)
    root_handler = _ListHandler(captured_root)
    hy_logger.addHandler(hy_handler)
    root_logger.addHandler(root_handler)
    orig_hy_level = hy_logger.level
    orig_root_level = root_logger.level
    hy_logger.setLevel(logging.INFO)
    root_logger.setLevel(logging.INFO)

    seen_config: dict[str, Any] = {}

    def _factory(cfg_dict: dict[str, Any], mode: str) -> FakeHyMemoryClient:
        seen_config["dict"] = cfg_dict
        seen_config["mode"] = mode
        return FakeHyMemoryClient()

    engine = None
    try:
        hm_cfg = HyMemorySettings(
            storage_dir=tmp_path / "hm-store",
            entrance_pass_file=str(pass_file),
            llm_protocol="entrance",
            llm_enable_thinking=False,
            llm_model="deepseek-flash",
            embedding_model="qwen3-vl-embedding",
            embedding_dims=2560,
            embedding_send_dimensions=False,
        )
        engine = build_hy_memory_engine(hm_cfg, client_factory=_factory)
        assert engine.config.llm_protocol == "entrance"
        assert engine.config.llm_enable_thinking is False
        assert engine.config.embedding_send_dimensions is False
        assert engine.config.embedding_dims == 2560
        assert fake_host in (engine.config.llm_base_url or "")
        assert fake_host in (engine.config.embedding_base_url or "")
        await engine.initialize()
        assert "dict" in seen_config

        # 向子 logger 与 httpx logger 写入包含假域名与假令牌的日志，必须全部被脱敏。
        logging.getLogger("hy_memory.core.embed_service").info(
            "POST https://%s/v1/embeddings Authorization: Bearer %s", fake_host, fake_key
        )
        logging.getLogger("httpx").info("HTTP Request: POST https://%s/v1/chat/completions key=%s", fake_host, fake_key)

        assert captured_hy
        assert captured_root
        for line in (*captured_hy, *captured_root):
            assert fake_host not in line
            assert fake_key not in line
        assert any("<REDACTED_HOST>" in line for line in captured_hy)
        assert any("Bearer <REDACTED>" in line for line in captured_hy)
        assert any("<REDACTED_HOST>" in line and "<REDACTED_KEY>" in line for line in captured_root)

        await engine.close()
        engine = None
        assert not any(isinstance(f, HyMemoryLogRedactionFilter) for f in hy_handler.filters)
        assert not any(isinstance(f, HyMemoryLogRedactionFilter) for f in root_handler.filters)
    finally:
        if engine is not None:
            await engine.close()
        hy_logger.removeHandler(hy_handler)
        root_logger.removeHandler(root_handler)
        hy_logger.setLevel(orig_hy_level)
        root_logger.setLevel(orig_root_level)


def test_voice_presence_entrance_shared_door_and_silero_vad(tmp_path: Path) -> None:
    """验证 VOICE_ENTRANCE_PASS_FILE 装配 alibaba ASR+TTS 共享同一个 Door 且 silero VAD 正常加载。"""
    fake_host = "voice-unit.example.invalid"
    fake_key = "aep_" + ("V" * 43)
    pass_file = _write_fake_pass_file(tmp_path / "voice-pass", host=fake_host, key=fake_key)

    voice_cfg = VoiceSettings(
        enabled=True,
        entrance_pass_file=str(pass_file),
        asr_provider="alibaba",
        tts_provider="alibaba",
        vad_provider="silero",
        max_concurrent_sessions=5,
    )
    rt = build_presence_runtime(voice_cfg)
    assert rt is not None
    assert isinstance(rt._vad, SileroVADDriver)
    asr, tts = rt._drivers_for("unit-scope")
    assert asr.lines.door is tts.lines.door
    assert asr.lines.door.address == f"wss://{fake_host}/v1/voice"
    assert asr.lines.door.api_key == fake_key
