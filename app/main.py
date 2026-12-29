"""灵犀（Wisp）后端服务 ASGI 组合根与 IDE 可直启入口。"""

from __future__ import annotations

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    # 支持 IDE 直接运行 app/main.py 或在 app/ 目录运行 python main.py，与 python -m app.main 保持同一导入路径。
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncio
import logging
from collections.abc import Callable
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any, AsyncIterator

from agent_core import ChatProvider
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from presence import Presence

from app.agent.wisp import WispAgentManager
from app.config import Settings, load_settings
from app.infrastructure.mcp_conch import McpConchClient
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.employee_pin import EmployeePinRepository
from app.repository.event import EventRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.reference import ChatTurnCitationRepository, ExternalReferenceRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.router import (
    artifacts_router,
    auth_router,
    chat_router,
    events_router,
    health_router,
    me_router,
    references_router,
    relays_router,
    voice_router,
    work_notes_router,
)
from app.service.artifact import ArtifactService
from app.service.artifact_render import ArtifactRenderService
from app.service.auth import AuthService
from app.service.auth_adapters import (
    AuthProviderRegistry,
    DingTalkH5AuthAdapter,
    FeishuH5AuthAdapter,
    WebPinAuthAdapter,
)
from app.service.client_events import ClientEventHub
from app.service.errors import RateLimitError, ServiceError
from app.service.event import EventService
from app.service.guidance_note import GuidanceNoteService
from app.service.reference import ExternalReferenceService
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
    mcp_conch_client: McpConchClient | None = None,
) -> FastAPI:
    """构建 FastAPI 应用实例，全部业务路由挂在 API_PREFIX 下（默认无 /dev 前缀）。"""
    resolved = settings or load_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        db_resource = MySQLResource(resolved.mysql)
        redis_resource = RedisResource(resolved.redis)
        employee_repo = EmployeeRepository(db_resource)
        employee_pin_repo = EmployeePinRepository(db_resource)
        artifact_repo = ArtifactRepository(db_resource)
        work_note_repo = WorkNoteRepository(db_resource)
        relay_repo = RelayRepository(db_resource, max_hops=resolved.wisp.max_hops)
        event_repo = EventRepository(db_resource)
        guidance_repo = GuidanceNoteRepository(
            db_resource,
            max_active=resolved.wisp.guidance_max_active,
            default_remind_interval_hours=resolved.wisp.guidance_default_remind_interval_hours,
            default_max_reminders=resolved.wisp.guidance_default_max_reminders,
        )
        reference_repo = ExternalReferenceRepository(db_resource)
        turn_citation_repo = ChatTurnCitationRepository(db_resource)

        auth_provider_registry = AuthProviderRegistry(
            adapters=(
                WebPinAuthAdapter(
                    pin_repo=employee_pin_repo,
                    redis=redis_resource,
                    secret_key=resolved.app.auth_secret_key,
                    max_attempts=resolved.auth.pin_max_attempts,
                    lockout_seconds=resolved.auth.pin_lockout_seconds,
                    global_max_attempts=resolved.auth.pin_global_max_attempts,
                    verify_timeout_seconds=float(resolved.mysql.operation_timeout_seconds),
                ),
                DingTalkH5AuthAdapter(
                    enabled=resolved.auth.dingtalk_enabled,
                    corp_id=resolved.auth.dingtalk_corp_id,
                    app_key=resolved.auth.dingtalk_app_key,
                    app_secret=resolved.auth.dingtalk_app_secret,
                ),
                FeishuH5AuthAdapter(
                    enabled=resolved.auth.feishu_enabled,
                    app_id=resolved.auth.feishu_app_id,
                    app_secret=resolved.auth.feishu_app_secret,
                ),
            ),
            enabled_providers=resolved.auth.enabled_providers,
        )
        auth_service = AuthService(
            employee_repo,
            redis=redis_resource,
            session_ttl_seconds=resolved.auth.session_ttl_seconds,
            ws_ticket_ttl_seconds=resolved.voice.ws_ticket_ttl_seconds,
        )
        client_event_hub = ClientEventHub()
        artifact_service = ArtifactService(
            artifact_repo,
            data_dir=resolved.app.data_dir,
            policy=resolved.wisp,
            client_event_hub=client_event_hub,
        )
        work_note_service = WorkNoteService(
            work_note_repo,
            data_dir=resolved.app.data_dir,
            policy=resolved.wisp,
            artifact_service=artifact_service,
        )
        reference_service = ExternalReferenceService(
            reference_repo=reference_repo,
            turn_citation_repo=turn_citation_repo,
            artifact_repo=artifact_repo,
            artifact_service=artifact_service,
            work_note_repo=work_note_repo,
            relay_repo=relay_repo,
            employee_repo=employee_repo,
            work_note_service=work_note_service,
        )
        relay_service = RelayService(
            employee_repo,
            relay_repo,
            policy=resolved.wisp,
            artifact_service=artifact_service,
            reference_service=reference_service,
        )
        guidance_service = GuidanceNoteService(guidance_repo)
        event_service = EventService(
            event_repo,
            artifact_service=artifact_service,
            work_note_service=work_note_service,
        )
        if mcp_conch_client is not None:
            resolved_mcp_client: McpConchClient | None = mcp_conch_client
            owns_mcp_client = False
        elif resolved.mcp_conch.enabled:
            resolved_mcp_client = McpConchClient(resolved.mcp_conch)
            owns_mcp_client = True
        else:
            resolved_mcp_client = None
            owns_mcp_client = False
        artifact_render_service = ArtifactRenderService(
            artifact_repo=artifact_repo,
            artifact_service=artifact_service,
            mcp_client=resolved_mcp_client,
            mcp_settings=resolved.mcp_conch,
            max_rendered_bytes=resolved.wisp.artifact_max_upload_bytes,
        )
        artifact_service.bind_on_deleted(artifact_render_service.cancel_for_artifact)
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
            client_event_hub=client_event_hub,
            mcp_conch_client=resolved_mcp_client,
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
        application.state.redis = redis_resource
        application.state.employee_repo = employee_repo
        application.state.employee_pin_repo = employee_pin_repo
        application.state.artifact_repo = artifact_repo
        application.state.work_note_repo = work_note_repo
        application.state.relay_repo = relay_repo
        application.state.event_repo = event_repo
        application.state.guidance_repo = guidance_repo
        application.state.reference_repo = reference_repo
        application.state.turn_citation_repo = turn_citation_repo
        application.state.auth_provider_registry = auth_provider_registry
        application.state.auth_service = auth_service
        application.state.work_note_service = work_note_service
        application.state.artifact_service = artifact_service
        application.state.artifact_render_service = artifact_render_service
        application.state.reference_service = reference_service
        application.state.relay_service = relay_service
        application.state.event_service = event_service
        application.state.guidance_service = guidance_service
        application.state.agent_manager = agent_manager
        application.state.mcp_conch_client = resolved_mcp_client
        application.state.voice_registry = voice_registry
        application.state.client_event_hub = client_event_hub

        patrol_task: asyncio.Task[None] | None = None
        if manage_db_lifespan:
            await db_resource.start()
            await redis_resource.start()
            agent_manager.start()
            if resolved.wisp.guidance_patrol_enabled:
                interval = resolved.wisp.guidance_patrol_interval_seconds

                async def _patrol_loop() -> None:
                    while True:
                        await asyncio.sleep(interval)
                        try:
                            await guidance_service.run_patrol_once()
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            logger.warning("Guidance Box 巡检异常: type=%s", type(exc).__name__)

                patrol_task = asyncio.create_task(_patrol_loop())
            logger.info("MySQL 连接池、Redis 客户端初始化完成，并完成 agent-core MySQLStorage 校验。")
        try:
            yield
        finally:
            if patrol_task is not None:
                patrol_task.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await patrol_task
            client_event_hub.close()
            await voice_registry.close()
            await agent_manager.close()
            with suppress(Exception):
                await artifact_render_service.aclose()
            if owns_mcp_client and resolved_mcp_client is not None:
                with suppress(Exception):
                    await resolved_mcp_client.aclose()
            if manage_db_lifespan:
                await redis_resource.close()
                await db_resource.close()
                logger.info("Redis 客户端与 MySQL 连接池已安全关闭。")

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
        headers = (
            {"Retry-After": str(exc.retry_after_seconds)}
            if isinstance(exc, RateLimitError)
            else None
        )
        return JSONResponse(
            status_code=exc.status_code,
            content={"code": exc.code, "message": exc.message},
            headers=headers,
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
    application.include_router(auth_router, prefix=prefix)
    application.include_router(me_router, prefix=prefix)
    application.include_router(chat_router, prefix=prefix)
    application.include_router(work_notes_router, prefix=prefix)
    application.include_router(artifacts_router, prefix=prefix)
    application.include_router(relays_router, prefix=prefix)
    application.include_router(references_router, prefix=prefix)
    application.include_router(voice_router, prefix=prefix)
    application.include_router(events_router, prefix=prefix)
    return application


app = create_app()


if __name__ == "__main__":
    import uvicorn

    app_settings = load_settings().app
    logging.basicConfig(level=getattr(logging, app_settings.log_level, logging.INFO))
    # 禁用 Uvicorn 默认回环 forwarded_allow_ips 改写，统一交由 AUTH_TRUSTED_PROXY_CIDRS 白名单解析。
    uvicorn.run(
        "app.main:app",
        host="127.0.0.1",
        port=app_settings.port,
        reload=False,
        proxy_headers=False,
        reload_dirs=[str(Path(__file__).resolve().parent)],
    )
