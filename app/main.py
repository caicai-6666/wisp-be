"""灵犀（Wisp）后端服务 ASGI 组合根与 IDE 可直启入口。"""

from __future__ import annotations

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    # 支持 IDE 直接运行 app/main.py 或在 app/ 目录运行 python main.py，与 python -m app.main 保持同一导入路径。
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import logging
from collections.abc import Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

from agent_core import ChatProvider
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from presence import Presence

from app.agent.runtime import WispAgentManager
from app.config import Settings, load_settings
from app.infrastructure.mysql import MySQLResource
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.router import (
    artifacts_router,
    chat_router,
    guidance_notes_router,
    health_router,
    relays_router,
    voice_router,
    work_notes_router,
)
from app.service.artifact import ArtifactService
from app.service.auth import AuthService
from app.service.errors import ServiceError
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.voice import VoiceBridgeRegistry, build_presence_runtime
from app.service.work_note import WorkNoteService

logger = logging.getLogger(__name__)


def create_app(
    *,
    settings: Settings | None = None,
    manage_db_lifespan: bool = True,
    chat_provider: ChatProvider | None = None,
    count_tokens: Callable[..., Any] | None = None,
    hy_memory_client_factory: Callable[[dict[str, Any], str], Any] | None = None,
    presence_runtime: Presence | None = None,
) -> FastAPI:
    """构建 FastAPI 应用实例，全部业务路由挂在 API_PREFIX 下（默认无 /dev 前缀）。"""
    resolved = settings or load_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        db_resource = MySQLResource(resolved.mysql)
        employee_repo = EmployeeRepository(db_resource)
        artifact_repo = ArtifactRepository(db_resource)
        work_note_repo = WorkNoteRepository(db_resource)
        relay_repo = RelayRepository(db_resource, max_hops=resolved.wisp.max_hops)
        guidance_repo = GuidanceNoteRepository(
            db_resource,
            max_active=resolved.wisp.guidance_max_active,
        )

        auth_service = AuthService(
            employee_repo,
            secret_key=resolved.app.auth_secret_key,
            expire_minutes=resolved.app.access_token_expire_minutes,
            approver_auth_subjects=resolved.wisp.approver_auth_subjects,
            ws_ticket_ttl_seconds=resolved.voice.ws_ticket_ttl_seconds,
        )
        artifact_service = ArtifactService(
            artifact_repo,
            data_dir=resolved.app.data_dir,
            policy=resolved.wisp,
        )
        work_note_service = WorkNoteService(
            work_note_repo,
            artifact_service=artifact_service,
        )
        relay_service = RelayService(
            employee_repo,
            relay_repo,
            policy=resolved.wisp,
            artifact_service=artifact_service,
        )
        guidance_service = GuidanceNoteService(guidance_repo)
        agent_manager = WispAgentManager(
            settings=resolved,
            mysql=db_resource,
            employee_repo=employee_repo,
            relay_repo=relay_repo,
            work_note_service=work_note_service,
            artifact_service=artifact_service,
            relay_service=relay_service,
            guidance_service=guidance_service,
            chat_provider=chat_provider,
            count_tokens=count_tokens,
            hy_memory_client_factory=hy_memory_client_factory,
        )
        resolved_presence = (
            presence_runtime if presence_runtime is not None else build_presence_runtime(resolved.voice)
        )
        voice_registry = VoiceBridgeRegistry(presence_runtime=resolved_presence)

        async def _on_pending_review(relay: Any) -> None:
            await voice_registry.trigger_proactive_for_employee(relay.to_employee_id)

        relay_service.bind_callbacks(
            on_outbound_relay=agent_manager.handle_outbound_relay_callback,
            on_relay_reply_receipt=agent_manager.handle_relay_reply_receipt_callback,
            on_owner_direct_reply_notice=agent_manager.handle_owner_direct_reply_notice_callback,
            on_pending_owner_review=_on_pending_review,
        )

        application.state.settings = resolved
        application.state.mysql = db_resource
        application.state.employee_repo = employee_repo
        application.state.artifact_repo = artifact_repo
        application.state.work_note_repo = work_note_repo
        application.state.relay_repo = relay_repo
        application.state.guidance_repo = guidance_repo
        application.state.auth_service = auth_service
        application.state.work_note_service = work_note_service
        application.state.artifact_service = artifact_service
        application.state.relay_service = relay_service
        application.state.guidance_service = guidance_service
        application.state.agent_manager = agent_manager
        application.state.voice_registry = voice_registry

        if manage_db_lifespan:
            await db_resource.start()
            agent_manager.start()
            logger.info("MySQL 连接池初始化并完成 agent-core MySQLStorage 校验。")
        try:
            yield
        finally:
            await voice_registry.close()
            await agent_manager.close()
            if manage_db_lifespan:
                await db_resource.close()
                logger.info("MySQL 连接池已安全关闭。")

    application = FastAPI(
        title="灵犀（Wisp）后端服务",
        version="0.1.0",
        lifespan=lifespan,
    )

    @application.exception_handler(ServiceError)
    async def _service_exception_handler(
        request: Request,
        exc: ServiceError,
    ) -> JSONResponse:
        _ = request
        return JSONResponse(
            status_code=exc.status_code,
            content={"code": exc.code, "message": exc.message},
        )

    @application.exception_handler(RequestValidationError)
    async def _validation_exception_handler(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        # 脱敏返回 422：不回显原始字段名、敏感入参或校验堆栈。
        _ = (request, exc)
        return JSONResponse(
            status_code=422,
            content={"code": "invalid_request", "message": "请求参数格式不合法。"},
        )

    # 根路径 /health 供容器 HEALTHCHECK 探针，API_PREFIX 下挂载 /health 与全部前台业务路由。
    prefix = resolved.app.path_prefix
    application.include_router(health_router)
    application.include_router(health_router, prefix=prefix)
    application.include_router(chat_router, prefix=prefix)
    application.include_router(work_notes_router, prefix=prefix)
    application.include_router(artifacts_router, prefix=prefix)
    application.include_router(relays_router, prefix=prefix)
    application.include_router(guidance_notes_router, prefix=prefix)
    application.include_router(voice_router, prefix=prefix)
    return application


app = create_app()


if __name__ == "__main__":
    import uvicorn

    app_settings = load_settings().app
    logging.basicConfig(level=getattr(logging, app_settings.log_level, logging.INFO))
    uvicorn.run(
        "app.main:app",
        host="127.0.0.1",
        port=app_settings.port,
        reload=False,
        reload_dirs=[str(Path(__file__).resolve().parent)],
    )
