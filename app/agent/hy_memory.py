"""进程级共享 HyMemoryEngine 工厂（单引擎按 employee_id 派生隔离作用域）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agent_core.hy_memory import HyMemoryConfig, HyMemoryEngine

from app.config.wisp import HyMemorySettings


def build_hy_memory_engine(
    settings: HyMemorySettings,
    *,
    client_factory: Callable[[dict[str, Any], str], Any] | None = None,
) -> HyMemoryEngine:
    """创建单进程共享 HyMemoryEngine；模型未配置时延迟至实际调用才报错，不阻断 /health。"""
    config = HyMemoryConfig(
        enabled=True,
        storage_dir=settings.storage_dir,
        workspace_id="wisp",
        llm_base_url=settings.llm_base_url or None,
        llm_api_key=settings.llm_api_key,
        llm_model=settings.llm_model or None,
        embedding_base_url=settings.embedding_base_url or None,
        embedding_api_key=settings.embedding_api_key,
        embedding_model=settings.embedding_model or None,
        embedding_dims=settings.embedding_dims,
    )
    return HyMemoryEngine(config, client_factory=client_factory)
