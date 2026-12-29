"""presence WebSocket 语音桥接离线测试：安全票据鉴权、禁 query JWT、宿主配置装配、自动主动调度与打断截断。"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from presence import Turn
from starlette.websockets import WebSocketDisconnect

from app.agent.wisp import WispAgentManager
from app.config import Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.voice import VoiceSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.auth import RedisSessionStore, WS_APP_SUBPROTOCOL, WS_TICKET_SUBPROTOCOL_PREFIX
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.voice import WispVoiceHandler
from app.service.work_note import WorkNoteService
from tests.fakes import FakeChatProvider, FakeHyMemoryClient, make_fake_hy_memory_factory, make_finish_completion

_SECRET = "t012-voice-test-secret-key-min-32-chars"
_API = "/artisan-engine/wisp/api"


class _FakeWriter:
    def __init__(self, msg_id: str, spoken: list[tuple[str, str]]) -> None:
        self.message_id = msg_id
        self._spoken = spoken
        self._buf: list[str] = []
        self.retired = False

    def add(self, text: str) -> None:
        if text:
            self._buf.append(text)

    def done(self) -> None:
        if not self.retired:
            self._spoken.append((self.message_id, "".join(self._buf)))

    def retire(self) -> None:
        self.retired = True

    def __enter__(self) -> _FakeWriter:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None:
            self.retire()
        else:
            self.done()


class _FakeVoiceSession:
    def __init__(self) -> None:
        self.spoken: list[tuple[str, str]] = []
        self._seq = 0

    def open_message(self, message_id: str | None = None) -> _FakeWriter:
        self._seq += 1
        return _FakeWriter(message_id or f"msg-{self._seq}", self.spoken)


def _make_settings(
    mysql: MySQLResource,
    tmp_path: Path,
    *,
    redis: RedisResource | None = None,
    proactive: bool = True,
    cooldown: int = 5,
    voice_enabled: bool = True,
) -> Settings:
    voice_cfg = (
        VoiceSettings(
            enabled=True,
            asr_provider="fake",
            tts_provider="fake",
            vad_provider="fake",
            max_concurrent_sessions=10,
            ws_ticket_ttl_seconds=30,
        )
        if voice_enabled
        else VoiceSettings(enabled=False)
    )
    kwargs = {}
    if redis is not None:
        kwargs["redis"] = redis.settings
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(
            max_hops=3,
            voice_proactive_enabled=proactive,
            voice_cooldown_seconds=cooldown,
            guidance_max_active=5,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
        voice=voice_cfg,
        **kwargs,
    )


@pytest.mark.asyncio
async def test_voice_websocket_safe_ticket_auth_and_host_config_presence(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 VOICE_* 宿主配置免注入启动 Presence、拒绝 URL query 传凭据、Redis GETDEL 一次性票据不可重放且无明文。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-ws-a", display_name="语音测试员", auth_subject="sub-ws-a", wisp_tree_id="tree-ws-a"
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    token, *_ = await sessions.create(
        employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin"
    )
    app = create_app(
        settings=_make_settings(isolated_mysql, tmp_path, redis=isolated_redis, voice_enabled=True),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    with TestClient(app) as client:
        # 1. 无认证拒绝
        with pytest.raises(WebSocketDisconnect) as exc1:
            with client.websocket_connect(f"{_API}/voice/ws"):
                pass
        assert exc1.value.code == 4401

        # 2. URL query 传长期 JWT 必须拒绝
        with pytest.raises(WebSocketDisconnect) as exc2:
            with client.websocket_connect(f"{_API}/voice/ws?token={token}"):
                pass
        assert exc2.value.code == 4401

        # 3. 签发浏览器安全一次性票据，通过 Sec-WebSocket-Protocol 握手且服务端仅回显 wisp.v1
        t_resp = client.post(
            f"{_API}/voice/ticket",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert t_resp.status_code == 200
        ticket_data = t_resp.json()
        ticket = ticket_data["ticket"]
        assert ticket_data["subprotocol"] == WS_APP_SUBPROTOCOL

        with client.websocket_connect(
            f"{_API}/voice/ws",
            subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}"],
        ) as ws:
            assert ws.accepted_subprotocol == WS_APP_SUBPROTOCOL
            hello = json.loads(ws.receive_text())
            assert hello["type"] == "hello"
            ws.send_text(json.dumps({"type": "begin"}))
            welcome = json.loads(ws.receive_text())
            assert welcome["type"] == "welcome"
            ws.send_text(json.dumps({"type": "stop"}))

        # 4. 一次性票据消费即焚，重放必须拒绝
        with pytest.raises(WebSocketDisconnect) as exc3:
            with client.websocket_connect(
                f"{_API}/voice/ws",
                subprotocols=[WS_APP_SUBPROTOCOL, f"{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}"],
            ):
                pass
        assert exc3.value.code == 4401

        # 5. 非浏览器客户端 Authorization Bearer 头依然可用
        with client.websocket_connect(
            f"{_API}/voice/ws",
            headers={"Authorization": f"Bearer {token}"},
        ) as ws:
            hello = json.loads(ws.receive_text())
            assert hello["type"] == "hello"
            ws.send_text(json.dumps({"type": "begin"}))
            welcome = json.loads(ws.receive_text())
            assert welcome["type"] == "welcome"
            ws.send_text(json.dumps({"type": "stop"}))


@pytest.mark.asyncio
async def test_voice_auto_proactive_scheduler_triggers_after_cooldown_and_speaking(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """不手动调用 maybe_proactive_outreach：刚连接未说话时绑定会话，冷却期与说话期间静默等待，结束后自动单次播报。"""
    settings = _make_settings(isolated_mysql, tmp_path, proactive=True, cooldown=1)
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    work_note_svc = WorkNoteService(note_repo, data_dir=settings.app.data_dir)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guidance_svc = GuidanceNoteService(guide_repo)
    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guidance_svc,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    manager.start()
    try:
        alice = await emp_repo.create(
            employee_id="emp-ap-a", display_name="自动提醒测试员", auth_subject="sub-apa", wisp_tree_id="tree-apa"
        )
        bob = await emp_repo.create(
            employee_id="emp-ap-b", display_name="发问同事", auth_subject="sub-apb", wisp_tree_id="tree-apb"
        )

        # 使用真实 monotonic 时钟测试冷却窗自动醒来
        handler = WispVoiceHandler(
            employee=alice,
            agent_manager=manager,
            employee_repo=emp_repo,
            relay_service=relay_svc,
            policy=settings.wisp,
            clock=time.monotonic,
            proactive_poll_seconds=0.1,
        )
        session = _FakeVoiceSession()
        handler.attach_session(session)  # type: ignore[arg-type]

        # 冷却期内且用户正在说话时到达 pending_owner_review
        await handler.on_speaking(session, True)  # type: ignore[arg-type]
        relay = await relay_repo.create_outbound(
            owner_employee_id=bob.employee_id,
            to_employee_id=alice.employee_id,
            intent="ask",
            summary="绝不播报的正文内容",
        )
        relay = await relay_repo.request_owner_review(
            owner_employee_id=alice.employee_id,
            relay_id=relay.relay_id,
            expected_version=relay.version,
        )
        handler.notify_proactive_candidate()
        await asyncio.sleep(0.25)
        assert len(session.spoken) == 0

        # 结束说话后仍处于 1s 冷却期内，等待调度器自动重查并开口（不手动调用 maybe_proactive_outreach）
        await handler.on_speaking(session, False)  # type: ignore[arg-type]
        await asyncio.sleep(0.2)
        assert len(session.spoken) == 0

        # 冷却期满后自动抢占并播报一次（且不含正文摘要）
        deadline = time.monotonic() + 2.5
        while not session.spoken and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert len(session.spoken) == 1
        assert "发问同事" in session.spoken[0][1]
        assert "绝不播报的正文内容" not in session.spoken[0][1]

        reloaded = await relay_repo.get_for_owner(owner_employee_id=alice.employee_id, relay_id=relay.relay_id)
        assert reloaded is not None and reloaded.voice_reminded_at is not None

        # 再等几个周期确认不会二次催问
        await handler.on_heard(session, session.spoken[0][0], len(session.spoken[0][1]), "complete")  # type: ignore[arg-type]
        await asyncio.sleep(0.25)
        assert len(session.spoken) == 1
        await handler.stop_proactive_watcher()
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_voice_barge_in_truncates_history_and_proactive_claims_once(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证打断按实听字数截断历史（下轮不含未听尾部）及并发双会话链根锁单次抢占。"""
    settings = _make_settings(isolated_mysql, tmp_path, proactive=True, cooldown=5)
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)

    work_note_svc = WorkNoteService(note_repo, data_dir=settings.app.data_dir)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guidance_svc = GuidanceNoteService(guide_repo)
    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()

    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guidance_svc,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    manager.start()
    try:
        alice = await emp_repo.create(
            employee_id="emp-va", display_name="林听", auth_subject="sub-va", wisp_tree_id="tree-va", voice_dnd=False
        )
        bob = await emp_repo.create(
            employee_id="emp-vb", display_name="周问", auth_subject="sub-vb", wisp_tree_id="tree-vb"
        )

        now_val = [100.0]
        handler = WispVoiceHandler(
            employee=alice,
            agent_manager=manager,
            employee_repo=emp_repo,
            relay_service=relay_svc,
            policy=settings.wisp,
            clock=lambda: now_val[0],
        )
        fake_session = _FakeVoiceSession()

        full_reply = "你好，今天天气很不错，而且下午三点还有一个重要评审会。"
        chat.enqueue(make_finish_completion(full_reply))
        await handler.on_turn(fake_session, Turn(text="今天怎么样？", language="zh", began=0.0, ended=1.0))  # type: ignore[arg-type]
        msg_id, spoken_text = fake_session.spoken[0]
        assert spoken_text == full_reply

        await handler.on_heard(fake_session, msg_id, 11, "interrupted")  # type: ignore[arg-type]
        expected_heard = full_reply[:11]

        seen_turn2: list[str] = []

        def _turn2(messages, _tools, _idx):
            seen_turn2.append(json.dumps(messages, ensure_ascii=False))
            return make_finish_completion("好的，刚才那段我记住了。")

        chat.enqueue(_turn2)
        await handler.on_turn(fake_session, Turn(text="先别说了，记个事。", language="zh", began=2.0, ended=3.0))  # type: ignore[arg-type]
        assert expected_heard in seen_turn2[0]
        assert "重要评审会" not in seen_turn2[0]

        relay = await relay_repo.create_outbound(
            owner_employee_id=bob.employee_id,
            to_employee_id=alice.employee_id,
            intent="ask",
            summary="请确认周报提交时间",
        )
        relay = await relay_repo.request_owner_review(
            owner_employee_id=alice.employee_id,
            relay_id=relay.relay_id,
            expected_version=relay.version,
        )

        # 并发双会话抢占同一 correlation_id：严格仅 1 个赢家开口播报
        h1 = WispVoiceHandler(
            employee=alice, agent_manager=manager, employee_repo=emp_repo, relay_service=relay_svc, policy=settings.wisp, clock=lambda: 200.0
        )
        h2 = WispVoiceHandler(
            employee=alice, agent_manager=manager, employee_repo=emp_repo, relay_service=relay_svc, policy=settings.wisp, clock=lambda: 200.0
        )
        h1.set_last_activity_at(0.0)
        h2.set_last_activity_at(0.0)
        s1, s2 = _FakeVoiceSession(), _FakeVoiceSession()
        results = await asyncio.gather(
            h1.maybe_proactive_outreach(s1),  # type: ignore[arg-type]
            h2.maybe_proactive_outreach(s2),  # type: ignore[arg-type]
        )
        assert sorted(results) == [False, True]
        assert len(s1.spoken) + len(s2.spoken) == 1
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_voice_proactive_aborts_when_speaking_starts_during_query_and_serializes_two_chains(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """回归 REWORK #2 #2：查询期间开始说话须零播报、零抢占且版本不变；安静后自动仅播报 1 次；双调度/双链不并发播放。"""
    settings = _make_settings(isolated_mysql, tmp_path, proactive=True, cooldown=0)
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    guide_repo = GuidanceNoteRepository(isolated_mysql, max_active=5)
    artifact_svc = ArtifactService(art_repo, data_dir=settings.app.data_dir, policy=settings.wisp)
    work_note_svc = WorkNoteService(note_repo, artifact_service=artifact_svc)
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=artifact_svc)
    guidance_svc = GuidanceNoteService(guide_repo)
    manager = WispAgentManager(
        settings=settings,
        mysql=isolated_mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=work_note_svc,
        artifact_service=artifact_svc,
        relay_service=relay_svc,
        guidance_service=guidance_svc,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    manager.start()
    try:
        alice = await emp_repo.create(
            employee_id="emp-rc-a", display_name="竞态测试员", auth_subject="sub-rca", wisp_tree_id="tree-rca"
        )
        bob = await emp_repo.create(
            employee_id="emp-rc-b", display_name="提问同事", auth_subject="sub-rcb", wisp_tree_id="tree-rcb"
        )
        relay = await relay_repo.create_outbound(
            owner_employee_id=bob.employee_id,
            to_employee_id=alice.employee_id,
            intent="ask",
            summary="绝不外泄摘要",
        )
        relay = await relay_repo.request_owner_review(
            owner_employee_id=alice.employee_id,
            relay_id=relay.relay_id,
            expected_version=relay.version,
        )
        initial_version = relay.version

        entered_list = asyncio.Event()
        release_list = asyncio.Event()
        orig_list_relays = RelayService.list_relays

        async def _delayed_list_relays(self, *args, **kwargs):
            if not entered_list.is_set():
                entered_list.set()
                await release_list.wait()
            return await orig_list_relays(self, *args, **kwargs)

        monkeypatch.setattr(RelayService, "list_relays", _delayed_list_relays)

        handler = WispVoiceHandler(
            employee=alice,
            agent_manager=manager,
            employee_repo=emp_repo,
            relay_service=relay_svc,
            policy=settings.wisp,
            clock=time.monotonic,
            proactive_poll_seconds=0.05,
        )
        session = _FakeVoiceSession()
        handler.attach_session(session)  # type: ignore[arg-type]

        # 确定性同步：等待后台调度进入 list_relays，再模拟主人开始说话，最后放行查询
        await asyncio.wait_for(entered_list.wait(), timeout=2.0)
        await handler.on_speaking(session, True)  # type: ignore[arg-type]
        release_list.set()
        await asyncio.sleep(0.2)

        assert handler.is_speaking is True
        assert len(session.spoken) == 0
        reloaded_mid = await relay_repo.get_for_owner(owner_employee_id=alice.employee_id, relay_id=relay.relay_id)
        assert reloaded_mid is not None
        assert reloaded_mid.voice_reminded_at is None
        assert reloaded_mid.version == initial_version

        # 模拟直接并发调用 maybe_proactive_outreach 在说话中也必须返回 False
        assert await handler.maybe_proactive_outreach(session) is False  # type: ignore[arg-type]

        # 安静后调度器自动醒来并仅抢占播报 1 次
        await handler.on_speaking(session, False)  # type: ignore[arg-type]
        deadline = time.monotonic() + 2.0
        while not session.spoken and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert len(session.spoken) == 1
        reloaded_after = await relay_repo.get_for_owner(owner_employee_id=alice.employee_id, relay_id=relay.relay_id)
        assert reloaded_after is not None and reloaded_after.voice_reminded_at is not None

        # 双链串行化：当前正在播报第 1 条期间，即使新增不同 correlation_id 链，并发触发也不会重叠播报第 2 条
        relay2 = await relay_repo.create_outbound(
            owner_employee_id=bob.employee_id,
            to_employee_id=alice.employee_id,
            intent="handoff",
            summary="另一条独立链路",
        )
        relay2 = await relay_repo.request_owner_review(
            owner_employee_id=alice.employee_id,
            relay_id=relay2.relay_id,
            expected_version=relay2.version,
        )
        both = await asyncio.gather(
            handler.maybe_proactive_outreach(session),  # type: ignore[arg-type]
            handler.maybe_proactive_outreach(session),  # type: ignore[arg-type]
        )
        assert both == [False, False]
        assert len(session.spoken) == 1

        # 播报完毕后自动播报第 2 条（且仍仅 1 次）
        await handler.on_heard(session, session.spoken[0][0], len(session.spoken[0][1]), "complete")  # type: ignore[arg-type]
        deadline2 = time.monotonic() + 2.0
        while len(session.spoken) < 2 and time.monotonic() < deadline2:
            await asyncio.sleep(0.05)
        assert len(session.spoken) == 2
        reloaded2 = await relay_repo.get_for_owner(owner_employee_id=alice.employee_id, relay_id=relay2.relay_id)
        assert reloaded2 is not None and reloaded2.voice_reminded_at is not None

        await handler.stop_proactive_watcher()
    finally:
        await manager.close()
