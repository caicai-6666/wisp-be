"""Temporal 持久化工作流引擎配置（TEMPORAL_ENABLED=false 时零强依赖，不阻断 /health 与前台业务）。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .env import load_raw_env

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off"})


def _parse_bool(raw: str | None, *, default: bool = False) -> bool:
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in _TRUE_VALUES:
        return True
    if lowered in _FALSE_VALUES:
        return False
    raise ValueError(f"TEMPORAL_ENABLED 布尔值格式不合法：{raw!r}")


class TemporalSettings(BaseModel):
    """强类型 TEMPORAL_* 配置项。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    enabled: bool = Field(default=False)
    address: str = Field(default="127.0.0.1:10723", min_length=1)
    namespace: str = Field(default="wisp", min_length=1)
    task_queue: str = Field(default="wisp-relay-miner", min_length=1)

    @field_validator("address", "namespace", "task_queue")
    @classmethod
    def _strip_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Temporal 配置字段不能为空白字符串。")
        return cleaned


def load_temporal_settings(env_file: str | Path | None = None) -> TemporalSettings:
    """从 .env 与进程环境变量加载 Temporal 配置。"""
    env = load_raw_env(env_file)
    return TemporalSettings(
        enabled=_parse_bool(env.get("TEMPORAL_ENABLED"), default=False),
        address=env.get("TEMPORAL_ADDRESS") or "127.0.0.1:10723",
        namespace=env.get("TEMPORAL_NAMESPACE") or "wisp",
        task_queue=env.get("TEMPORAL_TASK_QUEUE") or "wisp-relay-miner",
    )
