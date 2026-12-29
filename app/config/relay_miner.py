"""后台跨员工交互事件链挖掘 Agent（relay_miner）配置（默认关闭定时调度，不自动消耗 Token）。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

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
    raise ValueError(f"RELAY_MINER 布尔配置格式不合法：{raw!r}")


def _parse_int(raw: str | None, *, default: int, name: str) -> int:
    if raw is None or raw == "":
        return default
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(f"{name} 不能为空白字符串。")
    try:
        return int(cleaned)
    except ValueError as exc:
        raise ValueError(f"{name} 必须为整数：{raw!r}") from exc


class RelayMinerSettings(BaseModel):
    """强类型 RELAY_MINER_* 配置项（均为非密钥参数）。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    enabled: bool = Field(default=False)
    interval_seconds: int = Field(default=1800, ge=30, le=86400)
    fresh_grace_minutes: int = Field(default=0, ge=0, le=10080)
    lookahead_hours: int = Field(default=72, ge=1, le=720)
    max_events_per_run: int = Field(default=10, ge=1, le=200)
    max_trace_nodes: int = Field(default=20, ge=1, le=20)
    max_trace_depth: int = Field(default=6, ge=1, le=6)
    stage2_enabled: bool = Field(default=True)
    closure_check_cooldown_hours: int = Field(default=24, ge=0, le=720)


def load_relay_miner_settings(env_file: str | Path | None = None) -> RelayMinerSettings:
    """从 .env 与进程环境变量加载 relay_miner 配置。"""
    env = load_raw_env(env_file)
    return RelayMinerSettings(
        enabled=_parse_bool(env.get("RELAY_MINER_ENABLED"), default=False),
        interval_seconds=_parse_int(
            env.get("RELAY_MINER_INTERVAL_SECONDS"),
            default=1800,
            name="RELAY_MINER_INTERVAL_SECONDS",
        ),
        fresh_grace_minutes=_parse_int(
            env.get("RELAY_MINER_FRESH_GRACE_MINUTES"),
            default=0,
            name="RELAY_MINER_FRESH_GRACE_MINUTES",
        ),
        lookahead_hours=_parse_int(
            env.get("RELAY_MINER_LOOKAHEAD_HOURS"),
            default=72,
            name="RELAY_MINER_LOOKAHEAD_HOURS",
        ),
        max_events_per_run=_parse_int(
            env.get("RELAY_MINER_MAX_EVENTS_PER_RUN"),
            default=10,
            name="RELAY_MINER_MAX_EVENTS_PER_RUN",
        ),
        max_trace_nodes=_parse_int(
            env.get("RELAY_MINER_MAX_TRACE_NODES"),
            default=20,
            name="RELAY_MINER_MAX_TRACE_NODES",
        ),
        max_trace_depth=_parse_int(
            env.get("RELAY_MINER_MAX_TRACE_DEPTH"),
            default=6,
            name="RELAY_MINER_MAX_TRACE_DEPTH",
        ),
        stage2_enabled=_parse_bool(env.get("RELAY_MINER_STAGE2_ENABLED"), default=True),
        closure_check_cooldown_hours=_parse_int(
            env.get("RELAY_MINER_CLOSURE_CHECK_COOLDOWN_HOURS"),
            default=24,
            name="RELAY_MINER_CLOSURE_CHECK_COOLDOWN_HOURS",
        ),
    )
