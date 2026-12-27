"""语音 WebSocket 票据接口 Schema。"""

from __future__ import annotations

from pydantic import BaseModel


class VoiceTicketResponse(BaseModel):
    ticket: str
    expires_in_seconds: int
    ws_path: str
    subprotocol: str
