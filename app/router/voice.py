"""presence WebSocket 语音桥接与浏览器安全一次性票据路由。"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Depends, Request, WebSocket
from presence import FastAPIWebSocketAdapter

from app.agent.runtime import WispAgentManager
from app.repository.employee import EmployeeRepository
from app.schema import VoiceTicketResponse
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
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> VoiceTicketResponse:
    """为浏览器客户端签发一次性短时 WS 票据，避免在 URL query 中传递长期 JWT。"""
    auth_service: AuthService = request.app.state.auth_service
    ticket, ttl_seconds = auth_service.issue_ws_ticket(current)
    prefix = request.app.state.settings.app.path_prefix
    return VoiceTicketResponse(
        ticket=ticket,
        expires_in_seconds=ttl_seconds,
        ws_path=f"{prefix}/voice/ws",
        subprotocol=WS_APP_SUBPROTOCOL,
    )


@router.websocket("/ws")
async def voice_websocket(websocket: WebSocket) -> None:
    """挂载 presence WebSocket 语音会话（支持 Bearer 头或 Sec-WebSocket-Protocol 一次性票据）。"""
    auth_service: AuthService = websocket.app.state.auth_service
    try:
        current, accepted_subprotocol = await auth_service.authenticate_websocket(websocket)
    except AuthenticationError:
        await websocket.close(code=4401, reason="unauthorized")
        return
    except AuthorizationError:
        await websocket.close(code=4403, reason="forbidden")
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
        if handler is None:
            return
        sessions = getattr(presence_runtime, "_sessions", None)
        session = sessions.get(ticket) if isinstance(sessions, dict) else None
        if session is not None:
            handler.attach_session(session)

    handler = WispVoiceHandler(
        employee=employee,
        agent_manager=agent_manager,
        employee_repo=employee_repo,
        relay_service=relay_service,
        policy=settings.wisp,
        on_active_session=_on_active_session,
    )
    voice_registry.register(employee.employee_id, handler)

    if accepted_subprotocol is not None:
        # 仅回显应用协议名 wisp.v1，绝不将票据回显给客户端。
        await websocket.accept(subprotocol=accepted_subprotocol)

    transport = _SessionObservingWebSocketAdapter(websocket, on_welcome=_on_welcome)
    try:
        await presence_runtime.serve(transport, handler=handler)
    finally:
        await handler.stop_proactive_watcher()
        voice_registry.unregister(employee.employee_id, handler)
