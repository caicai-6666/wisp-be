"""presence WebSocket 语音桥接、浏览器安全一次性票据与无状态思考强度调节路由。"""

from __future__ import annotations

import json
from collections.abc import Callable
from contextlib import suppress
from typing import Any

from fastapi import APIRouter, Body, Depends, Request, WebSocket
from presence import FastAPIWebSocketAdapter

from app.agent.wisp import WispAgentManager
from app.model import (
    DEFAULT_THINKING_EFFORT,
    ThinkingEffortLevel,
    VALID_THINKING_EFFORTS,
)
from app.repository.employee import EmployeeRepository
from app.schema import (
    UpdateVoiceThinkingEffortRequest,
    UpdateVoiceThinkingEffortResponse,
    VoiceTicketRequest,
    VoiceTicketResponse,
)
from app.service.auth import (
    AuthService,
    AuthenticatedEmployee,
    WS_APP_SUBPROTOCOL,
    get_current_employee,
)
from app.service.errors import AuthenticationError, AuthorizationError
from app.service.relay import RelayService
from app.service.voice import VoiceBridgeRegistry, WispVoiceHandler

router = APIRouter(prefix="/voice", tags=["voice"])


class _SessionObservingWebSocketAdapter(FastAPIWebSocketAdapter):
    """在 presence 发送 welcome 帧后立即触发宿主绑定回调，确保用户尚未开口即可调度主动问讯。"""

    def __init__(self, websocket: WebSocket, *, on_welcome: Callable[[str], None]) -> None:
        super().__init__(websocket)
        self._on_welcome = on_welcome
        self._welcome_seen = False

    async def send_text(self, data: str) -> None:
        await super().send_text(data)
        if not self._welcome_seen:
            try:
                parsed = json.loads(data)
            except ValueError:
                return
            if isinstance(parsed, dict) and parsed.get("type") == "welcome":
                ticket = parsed.get("ticket")
                if isinstance(ticket, str) and ticket:
                    self._welcome_seen = True
                    self._on_welcome(ticket)


@router.post("/ticket", response_model=VoiceTicketResponse)
async def issue_voice_ws_ticket(
    request: Request,
    payload: VoiceTicketRequest | None = Body(default=None),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> VoiceTicketResponse:
    """为浏览器客户端签发一次性短时 WS 票据（兼容空 body，默认 thinking_effort=none）。"""
    auth_service: AuthService = request.app.state.auth_service
    effort: ThinkingEffortLevel = (
        payload.thinking_effort if payload is not None else DEFAULT_THINKING_EFFORT
    )
    ticket, ttl_seconds = await auth_service.issue_ws_ticket(current, thinking_effort=effort)
    prefix = request.app.state.settings.app.path_prefix
    return VoiceTicketResponse(
        ticket=ticket,
        expires_in_seconds=ttl_seconds,
        ws_path=f"{prefix}/voice/ws",
        subprotocol=WS_APP_SUBPROTOCOL,
    )


@router.patch("/thinking-effort", response_model=UpdateVoiceThinkingEffortResponse)
async def update_voice_thinking_effort(
    payload: UpdateVoiceThinkingEffortRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> UpdateVoiceThinkingEffortResponse:
    """纯内存实时更新当前员工活跃语音会话的思考强度档位（零落库、无活跃会话时幂等返回 false）。"""
    voice_registry: VoiceBridgeRegistry = request.app.state.voice_registry
    updated = voice_registry.update_thinking_effort(current.employee_id, payload.thinking_effort)
    return UpdateVoiceThinkingEffortResponse(
        thinking_effort=payload.thinking_effort,
        active_session_updated=updated,
    )


@router.websocket("/ws")
async def voice_websocket(websocket: WebSocket) -> None:
    """挂载 presence WebSocket 语音会话（支持 Bearer 头 + query 档位，或票据子协议且以票据档位为准）。"""
    auth_service: AuthService = websocket.app.state.auth_service
    try:
        current, accepted_subprotocol, ticket_thinking_effort = await auth_service.authenticate_websocket(websocket)
    except AuthenticationError as exc:
        if exc.code == "ws_ticket_session_inactive":
            raw_proto = websocket.headers.get("sec-websocket-protocol") or ""
            offered = [part.strip() for part in raw_proto.split(",") if part.strip()]
            # 仅回显应用协议名 wisp.v1，绝不回显 wisp-ticket.*。
            if WS_APP_SUBPROTOCOL in offered:
                await websocket.accept(subprotocol=WS_APP_SUBPROTOCOL)
            else:
                await websocket.accept()
            await websocket.close(code=4401, reason="unauthorized")
            return
        await websocket.close(code=4401, reason="unauthorized")
        return
    except AuthorizationError:
        await websocket.close(code=4403, reason="forbidden")
        return

    if ticket_thinking_effort is not None:
        effective_effort: ThinkingEffortLevel = ticket_thinking_effort
    else:
        raw_effort = (websocket.query_params.get("thinking_effort") or "").strip()
        if not raw_effort:
            effective_effort = DEFAULT_THINKING_EFFORT
        elif raw_effort in VALID_THINKING_EFFORTS:
            effective_effort = raw_effort  # type: ignore[assignment]
        else:
            # 鉴权已通过后先 accept 再发送应用层 close(4400)，避免真实 Uvicorn 将未接受连接转成 HTTP 403。
            await websocket.accept()
            await websocket.close(code=4400, reason="invalid_thinking_effort")
            return

    voice_registry: VoiceBridgeRegistry = websocket.app.state.voice_registry
    presence_runtime = voice_registry.presence_runtime
    if presence_runtime is None:
        await websocket.close(code=1011, reason="voice_runtime_unavailable")
        return

    employee_repo: EmployeeRepository = websocket.app.state.employee_repo
    employee = await employee_repo.get_by_id(current.employee_id)
    if employee is None or employee.status != "active":
        await websocket.close(code=4403, reason="forbidden")
        return

    agent_manager: WispAgentManager = websocket.app.state.agent_manager
    relay_service: RelayService = websocket.app.state.relay_service
    settings = websocket.app.state.settings

    handler: WispVoiceHandler | None = None

    def _on_active_session(session: Any) -> None:
        if handler is not None:
            voice_registry.bind_session(employee.employee_id, session, handler)

    def _on_welcome(ticket: str) -> None:
        if (
            handler is None
            or handler.is_closed
            or handler.is_evicted
            or not voice_registry.is_current(employee.employee_id, handler)
        ):
            return
        sessions = getattr(presence_runtime, "_sessions", None)
        session = sessions.get(ticket) if isinstance(sessions, dict) else None
        if session is not None:
            handler.attach_session(session)

    if accepted_subprotocol is not None:
        # 仅回显应用协议名 wisp.v1，绝不将票据回显给客户端。
        await websocket.accept(subprotocol=accepted_subprotocol)
    else:
        await websocket.accept()

    handler = WispVoiceHandler(
        employee=employee,
        agent_manager=agent_manager,
        employee_repo=employee_repo,
        relay_service=relay_service,
        policy=settings.wisp,
        thinking_effort=effective_effort,
        on_active_session=_on_active_session,
        client_event_hub=getattr(websocket.app.state, "client_event_hub", None),
    )
    transport = _SessionObservingWebSocketAdapter(websocket, on_welcome=_on_welcome)

    async def _check_active() -> bool:
        if current.session_hash and hasattr(auth_service, "is_session_hash_active"):
            return bool(
                await auth_service.is_session_hash_active(
                    employee_id=employee.employee_id,
                    session_hash=current.session_hash,
                )
            )
        return True

    try:
        activated = await voice_registry.activate_connection(
            employee.employee_id,
            handler,
            websocket=websocket,
            session_hash=current.session_hash,
            transport=transport,
            is_session_active=_check_active,
        )
        if not activated or not voice_registry.is_current(employee.employee_id, handler):
            handler.mark_evicted()
            with suppress(Exception):
                await transport.close(code=4409, reason="session_replaced")
            return
        await presence_runtime.serve(transport, handler=handler)
    finally:
        await handler.stop_proactive_watcher()
        voice_registry.unregister(employee.employee_id, handler)
