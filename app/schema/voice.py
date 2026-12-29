"""语音 WebSocket 票据与无状态思考强度调节 Schema。"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

from app.model.thinking import DEFAULT_THINKING_EFFORT, ThinkingEffortLevel


class VoiceTicketRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    thinking_effort: ThinkingEffortLevel = DEFAULT_THINKING_EFFORT


class VoiceTicketResponse(BaseModel):
    ticket: str
    expires_in_seconds: int
    ws_path: str
    subprotocol: str


class UpdateVoiceThinkingEffortRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    thinking_effort: ThinkingEffortLevel


class UpdateVoiceThinkingEffortResponse(BaseModel):
    thinking_effort: ThinkingEffortLevel
    active_session_updated: bool
