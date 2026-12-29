"""对话 SSE 与任务树重同步接口 Schema。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.model import ReferenceType
from app.model.thinking import DEFAULT_THINKING_EFFORT, ThinkingEffortLevel


class ChatStreamRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    message: str = Field(min_length=1, max_length=8000)
    channel: Literal["text", "voice"] = "text"
    thinking_effort: ThinkingEffortLevel = DEFAULT_THINKING_EFFORT
    artifact_ids: list[str] = Field(default_factory=list, max_length=20)
    note_ids: list[str] = Field(default_factory=list, max_length=20)
    relay_ids: list[str] = Field(default_factory=list, max_length=20)
    merge_with_previous: bool = False


class TurnCitationResponse(BaseModel):
    ref_type: ReferenceType
    ref_id: str
    available: bool
    title: str | None = None
    owner_display_name: str | None = None
    status: str


class TreeNodeResponse(BaseModel):
    id: str
    parent_id: str | None
    source: str
    status: str
    question: str
    answer: str | None = None
    rounds: int = 0
    citations: list[TurnCitationResponse] = Field(default_factory=list)


class TreeViewResponse(BaseModel):
    tree_id: str
    head: str | None
    active: str | None
    workspace_retention: str
    nodes: list[TreeNodeResponse]
