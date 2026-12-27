"""对话 SSE 与任务树重同步接口 Schema。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ChatStreamRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    message: str = Field(min_length=1, max_length=8000)
    channel: Literal["text", "voice"] = "text"
    artifact_ids: list[str] = Field(default_factory=list, max_length=20)
    merge_with_previous: bool = False


class TreeNodeResponse(BaseModel):
    id: str
    parent_id: str | None
    source: str
    status: str
    question: str
    answer: str | None = None
    rounds: int = 0


class TreeViewResponse(BaseModel):
    tree_id: str
    head: str | None
    active: str | None
    workspace_retention: str
    nodes: list[TreeNodeResponse]
