"""端侧实时事件流与移动纯语音文件卡片操作回执 Schema。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

SurfaceActionType = Literal[
    "uploaded",
    "dismissed",
    "cancelled",
]


class SurfaceActionRequest(BaseModel):
    """前端操作活跃文件卡片后上行的结构化回执请求。"""

    model_config = ConfigDict(extra="forbid")

    action: SurfaceActionType
    artifact_id: str | None = Field(default=None, min_length=36, max_length=36)
    note: str | None = Field(default=None, max_length=300)
    trigger_reply: bool = Field(default=True)


class SurfaceActionResponse(BaseModel):
    """卡片回执处理结果（含幂等标识与触发接话渠道）。"""

    surface_id: str
    status: Literal["completed", "dismissed"]
    already_handled: bool
    delivered_via: Literal["voice", "task", "none"]
    triggered_task_id: str | None = None
