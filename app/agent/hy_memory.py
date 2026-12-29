"""进程级共享 HyMemoryEngine 工厂（单引擎按 employee_id 派生隔离作用域，并挂载宿主日志脱敏）。"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from agent_core.hy_memory import (
    HyMemoryConfig,
    HyMemoryEngine,
    HyMemoryLogRedactionFilter,
    install_hy_memory_log_redaction,
    uninstall_hy_memory_log_redaction,
)

from app.config.entrance import validate_and_load_http_entrance_pass
from app.config.wisp import HyMemorySettings

# 仅向指定 logger 既有 handlers 挂载幂等、可逆的脱敏 Filter，不改动宿主全局 root logger 级别或策略。
HOST_HY_MEMORY_REDACTION_LOGGERS: tuple[str, ...] = (
    "hy_memory",
    "httpx",
    "httpcore",
    "openai",
    "",
)


class _RedactingHyMemoryEngine(HyMemoryEngine):
    """在引擎生命周期内持续安装并最终卸载 hy-memory 日志脱敏 Filter，防私有网关地址泄露。"""

    def __init__(
        self,
        config: HyMemoryConfig,
        *,
        client_factory: Callable[[dict[str, Any], str], Any] | None = None,
        logger_names: tuple[str, ...] = HOST_HY_MEMORY_REDACTION_LOGGERS,
    ) -> None:
        super().__init__(config, client_factory=client_factory)
        self._redaction_logger_names = logger_names
        self._redaction_attachments: list[tuple[logging.Handler, HyMemoryLogRedactionFilter]] = []
        self._ensure_redaction_installed()

    def _ensure_redaction_installed(self) -> None:
        new_attachments = install_hy_memory_log_redaction(
            self._config,
            logger_names=self._redaction_logger_names,
        )
        if new_attachments:
            self._redaction_attachments.extend(new_attachments)

    async def _ensure_client(self) -> Any:
        self._ensure_redaction_installed()
        try:
            return await super()._ensure_client()
        finally:
            # hy-memory 初始化期间可能新建自身的 FileHandler / StreamHandler，初始化后立即补挂脱敏。
            self._ensure_redaction_installed()

    async def close(self) -> None:
        try:
            await super().close()
        finally:
            if self._redaction_attachments:
                uninstall_hy_memory_log_redaction(self._redaction_attachments)
                self._redaction_attachments.clear()


def build_hy_memory_engine(
    settings: HyMemorySettings,
    *,
    client_factory: Callable[[dict[str, Any], str], Any] | None = None,
) -> HyMemoryEngine:
    """创建单进程共享 HyMemoryEngine；模型未配置时延迟至实际调用才报错，不阻断 /health。"""
    if settings.entrance_pass_file:
        pass_url, pass_key = validate_and_load_http_entrance_pass(settings.entrance_pass_file)
        llm_base_url: str | None = pass_url
        llm_api_key = pass_key
        embedding_base_url: str | None = pass_url
        embedding_api_key = pass_key
    else:
        llm_base_url = settings.llm_base_url or None
        llm_api_key = settings.llm_api_key
        embedding_base_url = settings.embedding_base_url or None
        embedding_api_key = settings.embedding_api_key

    config = HyMemoryConfig(
        enabled=True,
        storage_dir=settings.storage_dir,
        workspace_id="wisp",
        llm_protocol=settings.llm_protocol,
        llm_enable_thinking=settings.llm_enable_thinking,
        llm_base_url=llm_base_url,
        llm_api_key=llm_api_key,
        llm_model=settings.llm_model or None,
        embedding_base_url=embedding_base_url,
        embedding_api_key=embedding_api_key,
        embedding_model=settings.embedding_model or None,
        embedding_dims=settings.embedding_dims,
        embedding_send_dimensions=settings.embedding_send_dimensions,
    )
    return _RedactingHyMemoryEngine(config, client_factory=client_factory)
