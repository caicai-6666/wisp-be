"""presence 语音桥接处理器、宿主运行时构建与主动开口静默调度器。"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, NamedTuple

from presence import Presence, PresenceConfig, SlotConfig, Turn, VoiceHandler, VoiceSession, Why

from app.config.voice import VoiceSettings
from app.config.wisp import WispPolicySettings
from app.model import (
    DEFAULT_THINKING_EFFORT,
    EmployeeRecord,
    ThinkingEffortLevel,
    VALID_THINKING_EFFORTS,
)
from app.repository.employee import EmployeeRepository
from app.service.client_events import ClientEventHub
from app.service.relay import RelayService

if TYPE_CHECKING:
    from app.agent.wisp.runtime import WispAgentManager

logger = logging.getLogger(__name__)


def build_presence_runtime(voice_settings: VoiceSettings) -> Presence | None:
    """依据 VOICE_* 宿主配置装配 Presence 实例；未启用时返回 None（不阻断 /health 启动）。"""
    if not voice_settings.enabled:
        return None
    if not voice_settings.asr_provider or not voice_settings.tts_provider:
        raise ValueError("VOICE_ENABLED=true 时必须显式配置 VOICE_ASR_PROVIDER 与 VOICE_TTS_PROVIDER。")

    asr_options: dict[str, Any] = {}
    if voice_settings.asr_provider == "alibaba":
        if voice_settings.entrance_pass_file:
            asr_options["entrance_pass_file"] = voice_settings.entrance_pass_file
        else:
            asr_key = voice_settings.asr_api_key.get_secret_value().strip()
            if not asr_key:
                raise ValueError(
                    "VOICE_ASR_PROVIDER=alibaba 时必须配置 VOICE_ASR_API_KEY 或 ENTRANCE_PASS_FILE。"
                )
            asr_options["api_key"] = asr_key
    if voice_settings.asr_model:
        asr_options["model"] = voice_settings.asr_model

    tts_options: dict[str, Any] = {}
    if voice_settings.tts_provider == "alibaba":
        if voice_settings.entrance_pass_file:
            tts_options["entrance_pass_file"] = voice_settings.entrance_pass_file
        else:
            tts_key = voice_settings.tts_api_key.get_secret_value().strip()
            if not tts_key:
                raise ValueError(
                    "VOICE_TTS_PROVIDER=alibaba 时必须配置 VOICE_TTS_API_KEY 或 ENTRANCE_PASS_FILE。"
                )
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
        thinking_effort: ThinkingEffortLevel = DEFAULT_THINKING_EFFORT,
        clock: Callable[[], float] = time.monotonic,
        on_active_session: Callable[[VoiceSession], None] | None = None,
        proactive_poll_seconds: float = 15.0,
        client_event_hub: ClientEventHub | None = None,
    ) -> None:
        if thinking_effort not in VALID_THINKING_EFFORTS:
            raise ValueError(f"非法思考强度档位：{thinking_effort!r}")
        self._employee = employee
        self._agent_manager = agent_manager
        self._employee_repo = employee_repo
        self._relay_service = relay_service
        self._policy = policy
        self._thinking_effort: ThinkingEffortLevel = thinking_effort
        self._clock = clock
        self._on_active_session = on_active_session
        self._proactive_poll_seconds = max(0.05, float(proactive_poll_seconds))
        self._client_event_hub = client_event_hub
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
        self._followup_tasks: set[asyncio.Task[Any]] = set()
        self._closed: bool = False
        self._evicted: bool = False

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def is_evicted(self) -> bool:
        return self._evicted

    @property
    def bound_session(self) -> VoiceSession | None:
        return self._bound_session

    def mark_evicted(self) -> None:
        """同步标记当前语音处理器已被踢出，立即阻断后续消息提交与主动播报。"""
        self._evicted = True
        self._closed = True
        self._proactive_wake.set()

    @property
    def thinking_effort(self) -> ThinkingEffortLevel:
        return self._thinking_effort

    def set_thinking_effort(self, effort: ThinkingEffortLevel) -> None:
        """纯内存更新当前语音会话思考强度档位，下一轮 on_turn 即刻生效（零落库）。"""
        if effort not in VALID_THINKING_EFFORTS:
            raise ValueError(f"非法思考强度档位：{effort!r}")
        self._thinking_effort = effort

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
        if self._closed or self._evicted:
            return
        self._bind_session(session)
        if not self._closed and (self._proactive_task is None or self._proactive_task.done()):
            self._proactive_task = asyncio.create_task(self._proactive_loop(session))
        self.notify_proactive_candidate()

    def notify_proactive_candidate(self) -> None:
        """唤醒主动问讯调度器，在冷却期或说话/播报结束后重新检查全部门禁。"""
        self._proactive_wake.set()

    async def stop_proactive_watcher(self) -> None:
        """断连或会话结束时立即停止主动问讯调度与在途卡片接话协程。"""
        self._closed = True
        self._proactive_wake.set()
        task = self._proactive_task
        self._proactive_task = None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await task
        followups = list(self._followup_tasks)
        self._followup_tasks.clear()
        for ft in followups:
            ft.cancel()
        for ft in followups:
            with suppress(asyncio.CancelledError, Exception):
                await ft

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

    async def _stream_task_to_voice_message(
        self,
        msg: Any,
        task: Any,
        *,
        employee_id: str,
    ) -> None:
        chunks: list[str] = []
        task_id = str(task.id)
        state = SpokenMessageState(
            message_id=msg.message_id,
            task_id=task_id,
            full_text="",
            is_proactive=False,
        )
        self._messages[msg.message_id] = state
        try:
            async for event in task.events(after_sequence=0):
                if event.type == "progress" and self._client_event_hub is not None:
                    self._client_event_hub.publish_progress(
                        employee_id,
                        task_id=task_id,
                        channel="voice",
                        progress_type=str(event.data.get("type") or "thinking"),
                        message=str(event.data.get("message") or "正在思考"),
                        active=True,
                    )
                elif event.type == "message.delta":
                    delta = str(event.data.get("delta") or "")
                    if delta:
                        if self._closed or self._evicted:
                            if self._playing_message_id == msg.message_id:
                                self._playing_message_id = None
                            with suppress(Exception):
                                msg.retire()
                            return
                        chunks.append(delta)
                        state.full_text = "".join(chunks)
                        msg.add(delta)
            result = await task.result()
            full_text = "".join(chunks)
            if not full_text and result is not None and result.answer:
                if self._closed or self._evicted:
                    if self._playing_message_id == msg.message_id:
                        self._playing_message_id = None
                    with suppress(Exception):
                        msg.retire()
                    return
                full_text = result.answer
                msg.add(full_text)
            state.full_text = full_text
            if (
                state.why == "interrupted"
                and state.heard_chars == 0
                and self._client_event_hub is not None
            ):
                self._client_event_hub.dismiss_by_task(
                    employee_id,
                    task_id=task_id,
                    reason="interrupted",
                )
            if self._closed or self._evicted:
                if self._playing_message_id == msg.message_id:
                    self._playing_message_id = None
                with suppress(Exception):
                    msg.retire()
                return
            msg.done()
        except Exception as exc:
            logger.warning("语音轮次处理异常: type=%s", type(exc).__name__)
            if self._playing_message_id == msg.message_id:
                self._playing_message_id = None
            self.notify_proactive_candidate()
            msg.retire()
            raise
        finally:
            if self._client_event_hub is not None:
                self._client_event_hub.publish_progress(
                    employee_id,
                    task_id=task_id,
                    channel="voice",
                    progress_type="thinking",
                    message="正在思考",
                    active=False,
                )

    async def _run_background_voice_stream(
        self,
        msg: Any,
        task: Any,
        *,
        employee_id: str,
    ) -> None:
        try:
            await self._stream_task_to_voice_message(msg, task, employee_id=employee_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            # 异常已在 _stream_task_to_voice_message 中脱敏记录并收尾消息。
            return

    async def submit_surface_followup(
        self,
        employee: EmployeeRecord,
        *,
        message: str,
        attachments: tuple[Any, ...] = (),
        supplemental: str = "",
    ) -> Any | None:
        """若当前语音会话在线空闲，立即开嗓流式接话并返回 task；否则返回 None 由上层回退主树任务。"""
        session = self._bound_session
        if self._closed or self._evicted or session is None:
            return None
        if getattr(session, "why", None) is not None:
            return None
        ended = getattr(session, "ended", None)
        if ended is not None and ended.is_set():
            return None
        if self._speaking or self._playing_message_id is not None:
            return None

        self._employee = employee
        msg = session.open_message()
        self._playing_message_id = msg.message_id
        self._last_activity_at = self._clock()
        try:
            task = await self._agent_manager.submit_user_message(
                employee,
                message=message,
                channel="voice",
                thinking_effort=self._thinking_effort,
                attachments=attachments,
                supplemental=supplemental,
            )
        except Exception:
            if self._playing_message_id == msg.message_id:
                self._playing_message_id = None
            msg.retire()
            raise
        if (
            self._closed
            or self._evicted
            or getattr(session, "why", None) is not None
            or (ended is not None and ended.is_set())
        ):
            if self._playing_message_id == msg.message_id:
                self._playing_message_id = None
            with suppress(Exception):
                msg.retire()
            return task
        bg = asyncio.create_task(
            self._run_background_voice_stream(msg, task, employee_id=employee.employee_id)
        )
        self._followup_tasks.add(bg)
        bg.add_done_callback(self._followup_tasks.discard)
        return task

    async def on_turn(self, session: VoiceSession, turn: Turn) -> None:
        if self._closed or self._evicted:
            return
        self._bind_session(session)
        self._last_activity_at = self._clock()
        if turn.last:
            await self.stop_proactive_watcher()
            return
        text = turn.text.strip()
        if not text:
            return

        fresh_emp = await self._employee_repo.get_by_id(self._employee.employee_id)
        if self._closed or self._evicted:
            return
        if fresh_emp is None or fresh_emp.status != "active":
            return
        self._employee = fresh_emp

        msg = session.open_message()
        self._playing_message_id = msg.message_id
        try:
            task = await self._agent_manager.submit_user_message(
                fresh_emp,
                message=text,
                channel="voice",
                thinking_effort=self._thinking_effort,
            )
        except Exception as exc:
            logger.warning("语音轮次处理异常: type=%s", type(exc).__name__)
            if self._playing_message_id == msg.message_id:
                self._playing_message_id = None
            self.notify_proactive_candidate()
            msg.retire()
            raise
        ended = getattr(session, "ended", None)
        if (
            self._closed
            or self._evicted
            or getattr(session, "why", None) is not None
            or (ended is not None and ended.is_set())
        ):
            if self._playing_message_id == msg.message_id:
                self._playing_message_id = None
            with suppress(Exception):
                msg.retire()
            return
        await self._stream_task_to_voice_message(msg, task, employee_id=fresh_emp.employee_id)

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
            # 首字前打断（用户完全没听到该轮回复）自动撤下该轮关联卡片；已听到部分则保留。
            if (
                why == "interrupted"
                and safe_chars == 0
                and state.task_id is not None
                and self._client_event_hub is not None
            ):
                self._client_event_hub.dismiss_by_task(
                    self._employee.employee_id,
                    task_id=state.task_id,
                    reason="interrupted",
                )
        self.notify_proactive_candidate()

    def has_active_proactive_watcher(self) -> bool:
        return not self._closed and self._proactive_task is not None and not self._proactive_task.done()

    def _can_speak_proactively_now(self, session: VoiceSession) -> bool:
        """同步复核全部实时语音禁开口条件（无 await，可供链根锁事务与播报前直接调用）。"""
        if self._closed or self._evicted or not self._policy.voice_proactive_enabled:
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
                    f"刚从团队脉络里感应到{item.counterpart_name}那边有一项{intent_label}需要你拿个主意，"
                    f"方便现在听一下吗？不方便就先放着。"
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


class _ActiveVoiceConnection(NamedTuple):
    session: VoiceSession | None
    handler: WispVoiceHandler
    websocket: Any | None = None
    session_hash: str | None = None
    transport: Any | None = None


async def _finalize_evicted(entry: _ActiveVoiceConnection, *, code: int, reason: str) -> None:
    """停止主动问讯并关闭被摘除连接的传输层与 VoiceSession（必须在员工锁外调用）。"""
    await entry.handler.stop_proactive_watcher()
    # 先关闭 transport/websocket，确保客户端收到精确的 4409/4401 关闭码，早于 VoiceSession._finish() 默认 1000。
    if entry.transport is not None:
        with suppress(Exception):
            await entry.transport.close(code=code, reason=reason)
    elif entry.websocket is not None:
        with suppress(Exception):
            await entry.websocket.close(code=code, reason=reason)

    sess = entry.session or entry.handler.bound_session
    if sess is not None:
        with suppress(Exception):
            sess.close(reason)


class VoiceBridgeRegistry:
    """维护当前进程内在线语音会话与可选 Presence 运行时实例。"""

    def __init__(self, presence_runtime: Presence | None = None) -> None:
        self.presence_runtime: Presence | None = presence_runtime
        self._active: dict[str, _ActiveVoiceConnection] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    def _lock_for(self, employee_id: str) -> asyncio.Lock:
        lock = self._locks.get(employee_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[employee_id] = lock
        return lock

    def is_current(self, employee_id: str, handler: WispVoiceHandler) -> bool:
        entry = self._active.get(employee_id)
        return entry is not None and entry.handler is handler and not handler.is_closed and not handler.is_evicted

    def register(
        self,
        employee_id: str,
        handler: WispVoiceHandler,
        *,
        websocket: Any | None = None,
        session_hash: str | None = None,
        transport: Any | None = None,
    ) -> None:
        self._active[employee_id] = _ActiveVoiceConnection(
            session=None,
            handler=handler,
            websocket=websocket,
            session_hash=session_hash,
            transport=transport,
        )

    def bind_session(self, employee_id: str, session: VoiceSession, handler: WispVoiceHandler) -> None:
        if handler.is_closed:
            return
        current = self._active.get(employee_id)
        if current is not None and current.handler is not handler:
            return
        if current is None:
            self._active[employee_id] = _ActiveVoiceConnection(session=session, handler=handler)
            return
        self._active[employee_id] = _ActiveVoiceConnection(
            session=session,
            handler=handler,
            websocket=current.websocket,
            session_hash=current.session_hash,
            transport=current.transport,
        )

    def unregister(self, employee_id: str, handler: WispVoiceHandler) -> None:
        current = self._active.get(employee_id)
        if current is not None and current.handler is handler:
            self._active.pop(employee_id, None)

    async def evict(
        self,
        employee_id: str,
        *,
        code: int = 4409,
        reason: str = "session_replaced",
        only_handler: WispVoiceHandler | None = None,
        exclude_handler: WispVoiceHandler | None = None,
        only_session_hash: str | None = None,
        exclude_session_hash: str | None = None,
    ) -> bool:
        """主动踢断匹配员工的活跃语音连接（锁内原子摘除并标 evicted，锁外关闭传输层与会话）。"""
        async with self._lock_for(employee_id):
            entry = self._active.get(employee_id)
            if entry is None:
                return False
            if only_handler is not None and entry.handler is not only_handler:
                return False
            if exclude_handler is not None and entry.handler is exclude_handler:
                return False
            if only_session_hash is not None and entry.session_hash != only_session_hash:
                return False
            if exclude_session_hash is not None and entry.session_hash == exclude_session_hash:
                return False

            self._active.pop(employee_id, None)
            entry.handler.mark_evicted()

        await _finalize_evicted(entry, code=code, reason=reason)
        return True

    async def evict_non_active(
        self,
        employee_id: str,
        *,
        expected_active_hash: str,
        stale_hashes: tuple[str, ...],
        get_active_hash: Callable[[], Awaitable[str | None]],
        code: int = 4409,
        reason: str = "session_replaced",
    ) -> bool:
        """在员工锁内复查最新活跃会话摘要，仅踢除已失效的旧语音连接，锁外执行关闭。"""
        stale_set = {h for h in stale_hashes if h}
        async with self._lock_for(employee_id):
            fresh_active = await get_active_hash()
            entry = self._active.get(employee_id)
            if entry is None:
                return False
            if fresh_active == expected_active_hash:
                should_evict = entry.session_hash != fresh_active
            else:
                should_evict = (
                    entry.session_hash is not None
                    and entry.session_hash in stale_set
                    and entry.session_hash != fresh_active
                )
            if not should_evict:
                return False
            self._active.pop(employee_id, None)
            entry.handler.mark_evicted()

        await _finalize_evicted(entry, code=code, reason=reason)
        return True

    async def activate_connection(
        self,
        employee_id: str,
        handler: WispVoiceHandler,
        *,
        websocket: Any,
        session_hash: str | None,
        transport: Any,
        is_session_active: Callable[[], Awaitable[bool]] | None = None,
        evict_code: int = 4409,
        evict_reason: str = "session_replaced",
    ) -> bool:
        """原子切换员工唯一语音连接：先校验新会话仍活跃，再摘除旧连接并登记新连接，锁外关闭旧连接后二次复核。"""
        async with self._lock_for(employee_id):
            if is_session_active is not None and not await is_session_active():
                handler.mark_evicted()
                return False
            prev = self._active.pop(employee_id, None)
            if prev is not None:
                prev.handler.mark_evicted()
            self._active[employee_id] = _ActiveVoiceConnection(
                session=None,
                handler=handler,
                websocket=websocket,
                session_hash=session_hash,
                transport=transport,
            )

        if prev is not None:
            await _finalize_evicted(prev, code=evict_code, reason=evict_reason)
            if not self.is_current(employee_id, handler):
                return False
            if is_session_active is not None:
                still_active = bool(await is_session_active())
                if not still_active:
                    evicted = await self.evict(
                        employee_id,
                        code=evict_code,
                        reason=evict_reason,
                        only_handler=handler,
                    )
                    if not evicted:
                        handler.mark_evicted()
                        with suppress(Exception):
                            await transport.close(code=evict_code, reason=evict_reason)
                    return False
        if not self.is_current(employee_id, handler):
            return False
        return True

    def update_thinking_effort(self, employee_id: str, thinking_effort: ThinkingEffortLevel) -> bool:
        """纯内存更新当前员工活跃语音会话的思考强度档位；无活跃会话时返回 False。"""
        entry = self._active.get(employee_id)
        if entry is None:
            return False
        entry.handler.set_thinking_effort(thinking_effort)
        return True

    async def dispatch_surface_followup(
        self,
        employee: EmployeeRecord,
        *,
        message: str,
        attachments: tuple[Any, ...] = (),
        supplemental: str = "",
    ) -> Any | None:
        """若员工存在活跃且空闲的在线语音会话，驱动其直接开口接话；否则返回 None 由上层回退主树任务。"""
        entry = self._active.get(employee.employee_id)
        if entry is None or entry.session is None:
            return None
        return await entry.handler.submit_surface_followup(
            employee,
            message=message,
            attachments=attachments,
            supplemental=supplemental,
        )

    async def trigger_proactive_for_employee(self, employee_id: str) -> bool:
        entry = self._active.get(employee_id)
        if entry is None:
            return False
        entry.handler.notify_proactive_candidate()
        if entry.session is None:
            return False
        # 若后台 _proactive_loop 已运行，由唯一调度器串行处理，避免双重调度并发抢占不同链。
        if entry.handler.has_active_proactive_watcher():
            return False
        return await entry.handler.maybe_proactive_outreach(entry.session)

    async def close(self) -> None:
        entries = list(self._active.values())
        self._active.clear()
        self._locks.clear()
        for entry in entries:
            entry.handler.mark_evicted()
            await _finalize_evicted(entry, code=1001, reason="server_shutdown")
        if self.presence_runtime is not None:
            await self.presence_runtime.close()
