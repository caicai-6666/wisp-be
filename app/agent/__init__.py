"""跨 Agent 共享装配层统一导出（采用延迟导入以兼容 Temporal 确定性工作流沙箱）。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .hy_memory import build_hy_memory_engine
    from .models import build_agent_models

__all__ = [
    "build_agent_models",
    "build_hy_memory_engine",
]


def __getattr__(name: str) -> Any:
    if name == "build_hy_memory_engine":
        from .hy_memory import build_hy_memory_engine

        return build_hy_memory_engine
    if name == "build_agent_models":
        from .models import build_agent_models

        return build_agent_models
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
