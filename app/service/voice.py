"""presence 语音桥接处理器、宿主运行时构建与主动开口静默调度器。"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from presence import Presence, PresenceConfig, SlotConfig, Turn, VoiceHandler, VoiceSession, Why

from app.config.voice import VoiceSettings
from app.config.wisp import WispPolicySettings
from app.model import EmployeeRecord
from app.repository.employee import EmployeeRepository
from app.service.relay import RelayService

if TYPE_CHECKING:
    from app.agent.runtime import WispAgentManager

logger = logging.getLogger(__name__)


def build_presence_runtime(voice_settings: VoiceSettings) -> Presence | None:
    """依据 VOICE_* 宿主配置装配 Presence 实例；未启用时返回 None（不阻断 /health 启动）。"""
    if not voice_settings.enabled:
        return None
    if not voice_settings.asr_provider or not voice_settings.tts_provider:
        raise ValueError("VOICE_ENABLED=true 时必须显式配置 VOICE_ASR_PROVIDER 与 VOICE_TTS_PROVIDER。")

    asr_options: dict[str, Any] = {}
    if voice_settings.asr_provider == "alibaba":
        asr_key = voice_settings.asr_api_key.get_secret_value().strip()
        if not asr_key:
            raise ValueError("VOICE_ASR_PROVIDER=alibaba 时必须配置 VOICE_ASR_API_KEY。")
        asr_options["api_key"] = asr_key
    if voice_settings.asr_model:
        asr_options["model"] = voice_settings.asr_model

    tts_options: dict[str, Any] = {}
    if voice_settings.tts_provider == "alibaba":
        tts_key = voice_settings.tts_api_key.get_secret_value().strip()
        if not tts_key:
            raise ValueError("VOICE_TTS_PROVIDER=alibaba 时必须配置 VOICE_TTS_API_KEY。")
        tts_options["api_key"] = tts_key
    if voice_settings.tts_model:
        tts_options["model"] = voice_settings.tts_model

    vad_options: dict[str, Any] = {}
    if voice_settings.vad_model_path:
        vad_options["model_path"] = voice_settings.vad_model_path

    config = PresenceConfig(
        asr=SlotConfig(provider=voice_settings.asr_provider, options=asr_options),
        tts=SlotConfig(provider=voice_settings.tts_provider, options=tts_options),
        vad=SlotConfig(provider=voice_settings.vad_provider or "silero", options=vad_options),
        max_concurrent_sessions=voice_settings.max_concurrent_sessions,
        enable_quick_phrases=False,
    )
    return Presence.from_config(config)


@dataclass
class SpokenMessageState:
    message_id: str
    task_id: str | None
    full_text: str
    is_proactive: bool = False
    heard_chars: int | None = None
    why: Why | None = None


@dataclass(frozen=True)
class HeardRecord:
    message_id: str
    task_id: str | None
    full_text: str
    heard_text: str
    heard_chars: int
    why: Why
    is_proactive: bool


class WispVoiceHandler(VoiceHandler):
    """实现 presence VoiceHandler：实听打断截断 + 静默等待冷却与状态复核后的自动主动问讯。"""

    def __init__(
        self,
        *,
        employee: EmployeeRecord,
        agent_manager: WispAgentManager,
        employee_repo: EmployeeRepository,
        relay_service: RelayService,
        policy: WispPolicySettings,
        clock: Callable[[], float] = time.monotonic,
        on_active_session: Callable[[VoiceSession], None] | None = None,
        proactive_poll_seconds: float = 15.0,
    ) -> None:
        self._employee = employee
        self._agent_manager = agent_manager
        self._employee_repo = employee_repo
        self._relay_service = relay_service
        self._policy = policy
        self._clock = clock
        self._on_active_session = on_active_session
        self._proactive_poll_seconds = max(0.05, float(proactive_poll_seconds))
        self._speaking: bool = False
        self._playing_message_id: str | None = None
        self._last_activity_at: float = clock()
        self._messages: dict[str, SpokenMessageState] = {}
        self.heard_records: list[HeardRecord] = []
        self.proactive_messages: list[str] = []
        self._bound_session: VoiceSession | None = None
        self._proactive_wake: asyncio.Event = asyncio.Event()
        self._proactive_lock: asyncio.Lock = asyncio.Lock()
        self._proactive_task: asyncio.Task[None] | None = None
        self._closed: bool = False

    @property
    def is_speaking(self) -> bool:
        return self._speaking

    @property
    def is_playing(self) -> bool:
        return self._playing_message_id is not None

    @property
    def last_activity_at(self) -> float:
        return self._last_activity_at

    def set_last_activity_at(self, ts: float) -> None:
        self._last_activity_at = ts

    def attach_session(self, session: VoiceSession) -> None:
        """在握手 welcome 时立即绑定会话并启动主动问讯静默调度（无需等待用户先说话）。"""
        self._bind_session(session)
        if not self._closed and (self._proactive_task is None or self._proactive_task.done()):
            self._proactive_task = asyncio.create_task(self._proactive_loop(session))
        self.notify_proactive_candidate()

    def notify_proactive_candidate(self) -> None:
        """唤醒主动问讯调度器，在冷却期或说话/播报结束后重新检查全部门禁。"""
        self._proactive_wake.set()

    async def stop_proactive_watcher(self) -> None:
        """断连或会话结束时立即停止主动问讯调度协程。"""
        self._closed = True
        self._proactive_wake.set()
        task = self._proactive_task
        self._proactive_task = None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await task

    def _bind_session(self, session: VoiceSession) -> None:
        self._bound_session = session
        if self._on_active_session is not None:
            self._on_active_session(session)

    async def _proactive_loop(self, session: VoiceSession) -> None:
        """在静默等待冷却窗/说话结束/播报结束后，重新检查开关、免打扰与状态并经链根锁单次播报。"""
        while not self._closed:
            wait_timeout = self._proactive_poll_seconds
            if (
                self._policy.voice_proactive_enabled
                and not self._speaking
                and self._playing_message_id is None
            ):
                remaining = self._policy.voice_cooldown_seconds - (self._clock() - self._last_activity_at)
                if remaining <= 0:
                    try:
                        await self.maybe_proactive_outreach(session)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.warning("主动语音提醒调度异常: type=%s", type(exc).__name__)
                else:
                    wait_timeout = max(0.05, min(wait_timeout, remaining + 0.02))

            self._proactive_wake.clear()
            if self._closed:
                return
            try:
                await asyncio.wait_for(self._proactive_wake.wait(), timeout=wait_timeout)
            except TimeoutError:
                continue

    async def on_speaking(self, session: VoiceSession, speaking: bool) -> None:
        self._bind_session(session)
        self._speaking = bool(speaking)
        self._last_activity_at = self._clock()
        if not self._speaking:
            self.notify_proactive_candidate()

    async def on_turn(self, session: VoiceSession, turn: Turn) -> None:
        self._bind_session(session)
        self._last_activity_at = self._clock()
        if turn.last:
            await self.stop_proactive_watcher()
            return
        text = turn.text.strip()
        if not text:
            return

        fresh_emp = await self._employee_repo.get_by_id(self._employee.employee_id)
        if fresh_emp is None or fresh_emp.status != "active":
            return
        self._employee = fresh_emp

        msg = session.open_message()
        self._playing_message_id = msg.message_id
        chunks: list[str] = []
        task_id: str | None = None
        try:
            task = await self._agent_manager.submit_user_message(
                fresh_emp,
                message=text,
                channel="voice",
            )
            task_id = task.id
            async for event in task.events(after_sequence=0):
                if event.type == "message.delta":
                    delta = str(event.data.get("delta") or "")
                    if delta:
                        chunks.append(delta)
                        msg.add(delta)
            result = await task.result()
            full_text = "".join(chunks)
            if not full_text and result is not None and result.answer:
                full_text = result.answer
                msg.add(full_text)
            self._messages[msg.message_id] = SpokenMessageState(
                message_id=msg.message_id,
                task_id=task_id,
                full_text=full_text,
                is_proactive=False,
            )
            msg.done()
        except Exception as exc:
            logger.warning("语音轮次处理异常: type=%s", type(exc).__name__)
            self._playing_message_id = None
            self.notify_proactive_candidate()
            msg.retire()
            raise

    async def on_heard(
        self,
        session: VoiceSession,
        message_id: str,
        chars: int,
        why: Why,
    ) -> None:
        self._bind_session(session)
        self._last_activity_at = self._clock()
        if self._playing_message_id == message_id:
            self._playing_message_id = None

        state = self._messages.get(message_id)
        if state is not None:
            safe_chars = max(0, min(int(chars), len(state.full_text)))
            heard_text = state.full_text[:safe_chars]
            state.heard_chars = safe_chars
            state.why = why
            self.heard_records.append(
                HeardRecord(
                    message_id=message_id,
                    task_id=state.task_id,
                    full_text=state.full_text,
                    heard_text=heard_text,
                    heard_chars=safe_chars,
                    why=why,
                    is_proactive=state.is_proactive,
                )
            )
            # presence FIFO 队列保证 on_heard 先于下一轮 on_turn 完成，此处同步截断持久化历史。
            if (
                why == "interrupted"
                and not state.is_proactive
                and state.task_id is not None
                and safe_chars < len(state.full_text)
            ):
                await self._agent_manager.truncate_voice_task_history(
                    self._employee,
                    task_id=state.task_id,
                    heard_text=heard_text,
                )
        self.notify_proactive_candidate()

    def has_active_proactive_watcher(self) -> bool:
        return not self._closed and self._proactive_task is not None and not self._proactive_task.done()

    def _can_speak_proactively_now(self, session: VoiceSession) -> bool:
        """同步复核全部实时语音禁开口条件（无 await，可供链根锁事务与播报前直接调用）。"""
        if self._closed or not self._policy.voice_proactive_enabled:
            return False
        if self._bound_session is not None and session is not self._bound_session:
            return False
        if getattr(session, "why", None) is not None:
            return False
        ended = getattr(session, "ended", None)
        if ended is not None and ended.is_set():
            return False
        if self._speaking or self._playing_message_id is not None:
            return False
        if (self._clock() - self._last_activity_at) < self._policy.voice_cooldown_seconds:
            return False
        return True

    async def maybe_proactive_outreach(self, session: VoiceSession) -> bool:
        """串行复核在线/说话/播报/冷却/开关/DND，并在链根锁事务 UPDATE 前与播报前再次同步复核。"""
        async with self._proactive_lock:
            if not self._can_speak_proactively_now(session):
                return False

            fresh_emp = await self._employee_repo.get_by_id(self._employee.employee_id)
            if fresh_emp is None or fresh_emp.status != "active" or fresh_emp.voice_dnd:
                return False
            self._employee = fresh_emp

            pending = await self._relay_service.list_relays(
                fresh_emp.employee_id,
                status_filter="pending_owner_review",
                direction="inbound",
                limit=20,
            )
            # 异步查询返回后立即重检实时状态，避免说话开始后继续进入抢占事务。
            if not self._can_speak_proactively_now(session):
                return False
            candidates = [it for it in pending if it.relay.voice_reminded_at is None]
            if not candidates:
                return False
            candidates.sort(key=lambda it: (it.relay.created_at, it.relay.relay_id))

            for item in candidates:
                if not self._can_speak_proactively_now(session):
                    return False
                claim = await self._relay_service.claim_voice_reminder(
                    fresh_emp.employee_id,
                    correlation_id=item.relay.correlation_id,
                    relay_id=item.relay.relay_id,
                    expected_version=item.relay.version,
                    pre_update_check=lambda: self._can_speak_proactively_now(session),
                )
                if not claim.claimed:
                    if claim.reason == "live_gate_blocked":
                        return False
                    continue
                # 事务提交后播报前再次复核实时门禁，防止提交瞬间说话/断连仍发声。
                if not self._can_speak_proactively_now(session):
                    return False
                intent_label = "交接事项" if item.relay.intent == "handoff" else "工作问询"
                utterance = (
                    f"刚有位同事（{item.counterpart_name}）发来一条{intent_label}，"
                    f"方便现在看下吗？不方便就先放着。"
                )
                with session.open_message() as msg:
                    self._playing_message_id = msg.message_id
                    self._messages[msg.message_id] = SpokenMessageState(
                        message_id=msg.message_id,
                        task_id=None,
                        full_text=utterance,
                        is_proactive=True,
                    )
                    msg.add(utterance)
                self.proactive_messages.append(utterance)
                return True
            return False


class VoiceBridgeRegistry:
    """维护当前进程内在线语音会话与可选 Presence 运行时实例。"""

    def __init__(self, presence_runtime: Presence | None = None) -> None:
        self.presence_runtime: Presence | None = presence_runtime
        self._active: dict[str, tuple[VoiceSession | None, WispVoiceHandler]] = {}

    def register(self, employee_id: str, handler: WispVoiceHandler) -> None:
        self._active[employee_id] = (None, handler)

    def bind_session(self, employee_id: str, session: VoiceSession, handler: WispVoiceHandler) -> None:
        self._active[employee_id] = (session, handler)

    def unregister(self, employee_id: str, handler: WispVoiceHandler) -> None:
        current = self._active.get(employee_id)
        if current is not None and current[1] is handler:
            self._active.pop(employee_id, None)

    async def trigger_proactive_for_employee(self, employee_id: str) -> bool:
        entry = self._active.get(employee_id)
        if entry is None:
            return False
        session, handler = entry
        handler.notify_proactive_candidate()
        if session is None:
            return False
        # 若后台 _proactive_loop 已运行，由唯一调度器串行处理，避免双重调度并发抢占不同链。
        if handler.has_active_proactive_watcher():
            return False
        return await handler.maybe_proactive_outreach(session)

    async def close(self) -> None:
        handlers = [handler for _, handler in self._active.values()]
        self._active.clear()
        for handler in handlers:
            await handler.stop_proactive_watcher()
        if self.presence_runtime is not None:
            await self.presence_runtime.close()
