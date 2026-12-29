"""移动端纯语音端侧实时事件 SSE 下行与卡片操作回执上行路由。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any, Literal

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.agent.wisp import WispAgentManager
from app.model import ensure_uuid_v4
from app.repository.employee import EmployeeRepository
from app.schema import SurfaceActionRequest, SurfaceActionResponse
from app.service.artifact import ArtifactService
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.client_events import ClientEventHub, EventSubscription
from app.service.errors import InvalidInputError, ResourceNotFoundError
from app.service.reference import ExternalReferenceService
from app.service.voice import VoiceBridgeRegistry
from app.tool.common import sanitize_inline

router = APIRouter(tags=["events"])


def _format_sse(event_name: str, payload: dict[str, Any]) -> str:
    return f"event: {event_name}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"


def _extract_pre_ready_eviction(sub: EventSubscription) -> tuple[str, dict[str, Any]] | None:
    """在发送 ready 前原子识别踢出事件，避免误发 ready 或丢失退出原因；不将普通 hub.close() 视作踢出。"""
    if sub.evicted_reason is not None:
        return ("session.replaced", {"reason": sub.evicted_reason})
    buffered: list[tuple[str, dict[str, Any]] | None] = []
    while True:
        try:
            item = sub.queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        if item is not None and item[0] == "session.replaced":
            return item
        buffered.append(item)
    for item in buffered:
        with suppress(asyncio.QueueFull):
            sub.queue.put_nowait(item)
    return None


async def _client_events_generator(
    hub: ClientEventHub,
    *,
    employee_id: str,
    request: Request,
    session_hash: str | None = None,
    auth_service: Any | None = None,
) -> AsyncIterator[str]:
    async with hub.subscribe(employee_id, session_hash=session_hash) as sub:
        is_active = True
        if (
            session_hash
            and auth_service is not None
            and hasattr(auth_service, "is_session_hash_active")
        ):
            is_active = bool(
                await auth_service.is_session_hash_active(
                    employee_id=employee_id,
                    session_hash=session_hash,
                )
            )
        eviction = _extract_pre_ready_eviction(sub)
        if eviction is not None:
            yield _format_sse(eviction[0], eviction[1])
            return
        if not is_active:
            yield _format_sse("session.replaced", {"reason": "session_replaced"})
            return
        yield _format_sse("ready", sub.ready_payload)
        while not hub.is_closed:
            if await request.is_disconnected():
                return
            try:
                item = await asyncio.wait_for(sub.queue.get(), timeout=hub.heartbeat_seconds)
            except TimeoutError:
                yield ": keepalive\n\n"
                continue
            if item is None:
                return
            event_name, payload = item
            yield _format_sse(event_name, payload)


@router.get("/events/stream")
async def stream_client_events(
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> StreamingResponse:
    """订阅当前员工实时状态进度与端侧卡片事件流（首帧 ready 快照 + 心跳；被顶替时发送 session.replaced 后结束）。"""
    hub: ClientEventHub = request.app.state.client_event_hub
    auth_service = getattr(request.app.state, "auth_service", None)
    return StreamingResponse(
        _client_events_generator(
            hub,
            employee_id=current.employee_id,
            request=request,
            session_hash=current.session_hash,
            auth_service=auth_service,
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/surfaces/{surface_id}/action", response_model=SurfaceActionResponse)
async def handle_surface_action(
    surface_id: str,
    payload: SurfaceActionRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> SurfaceActionResponse:
    """处理端侧卡片操作回执：校验归属与参数、原子幂等关单、按需驱动在线语音或主树接话。"""
    hub: ClientEventHub = request.app.state.client_event_hub
    employee_repo: EmployeeRepository = request.app.state.employee_repo
    artifact_service: ArtifactService = request.app.state.artifact_service
    reference_service: ExternalReferenceService = request.app.state.reference_service
    agent_manager: WispAgentManager = request.app.state.agent_manager
    voice_registry: VoiceBridgeRegistry = request.app.state.voice_registry

    existing = hub.get_surface_for_owner(current.employee_id, surface_id)
    if existing is None:
        raise ResourceNotFoundError("surface_not_found", "卡片不存在或无权限操作。")

    if existing.status != "open":
        return SurfaceActionResponse(
            surface_id=existing.surface_id,
            status="completed" if existing.status == "completed" else "dismissed",
            already_handled=True,
            delivered_via="none",
            triggered_task_id=None,
        )

    action = payload.action
    resolved_artifact_id: str | None = None
    followup_message: str | None = None
    resolved_citations: Any = None
    target_status: Literal["completed", "dismissed"] = "dismissed"
    dismiss_reason = action

    # 所有参数与归属校验均在关闭卡片之前执行，失败时保留活跃卡片不变。
    if action == "uploaded":
        if existing.kind != "request_upload":
            raise InvalidInputError("surface_action_mismatch", "当前卡片不支持 uploaded 动作。")
        if not payload.artifact_id:
            raise InvalidInputError("artifact_id_required", "uploaded 动作必须提供 artifact_id。")
        try:
            resolved_artifact_id = ensure_uuid_v4(payload.artifact_id, field_name="artifact_id")
        except ValueError as exc:
            raise InvalidInputError("invalid_artifact_id", "artifact_id 格式不合法。") from exc
        artifact = await artifact_service.get_accessible_artifact(
            current.employee_id, artifact_id=resolved_artifact_id
        )
        if artifact.employee_id != current.employee_id:
            raise ResourceNotFoundError("artifact_not_found", "上传文件不存在或无权限操作。")
        vis_label = "公开" if artifact.visibility == "shareable" else "隐藏"
        followup_message = (
            f"我刚上传好了文件《{artifact.filename}》（当前可见性：{vis_label}），"
            "请你帮我看一下并继续刚才的事。"
        )
        target_status = "completed"
    elif action == "cancelled":
        target_status = "dismissed"
        if existing.kind == "request_upload":
            followup_message = "我先不上传文件了，我们继续聊吧。"
    elif action == "dismissed":
        target_status = "dismissed"

    if followup_message is not None and payload.note:
        clean_note = sanitize_inline(payload.note, max_len=300)
        if clean_note:
            followup_message = f"{followup_message} 补充说明：{clean_note}"

    # 若需回流，提前构造引用上下文，避免关闭后失败却无法告知。
    if action == "uploaded" and payload.trigger_reply and resolved_artifact_id is not None:
        resolved_citations = await reference_service.resolve_and_build_chat_citations(
            current.employee_id,
            artifact_ids=[resolved_artifact_id],
        )

    surface, already_handled = hub.mark_surface_handled(
        current.employee_id,
        surface_id,
        status=target_status,
        dismiss_reason=dismiss_reason,
    )
    if surface is None:
        raise ResourceNotFoundError("surface_not_found", "卡片不存在或无权限操作。")
    if already_handled:
        return SurfaceActionResponse(
            surface_id=surface.surface_id,
            status="completed" if surface.status == "completed" else "dismissed",
            already_handled=True,
            delivered_via="none",
            triggered_task_id=None,
        )

    if not payload.trigger_reply or followup_message is None:
        return SurfaceActionResponse(
            surface_id=surface.surface_id,
            status=target_status,
            already_handled=False,
            delivered_via="none",
            triggered_task_id=None,
        )

    employee = await employee_repo.get_by_id(current.employee_id)
    if employee is None or employee.status != "active":
        return SurfaceActionResponse(
            surface_id=surface.surface_id,
            status=target_status,
            already_handled=False,
            delivered_via="none",
            triggered_task_id=None,
        )

    attachments = resolved_citations.attachments if resolved_citations is not None else ()
    supplemental = resolved_citations.supplemental if resolved_citations is not None else ""

    task = await voice_registry.dispatch_surface_followup(
        employee,
        message=followup_message,
        attachments=attachments,
        supplemental=supplemental,
    )
    delivered_via: Literal["voice", "task", "none"]
    if task is not None:
        delivered_via = "voice"
    else:
        task = await agent_manager.submit_user_message(
            employee,
            message=followup_message,
            channel="text",
            attachments=attachments,
            supplemental=supplemental,
        )
        delivered_via = "task"

    if resolved_citations is not None:
        await reference_service.record_chat_turn_and_external_refs(
            current.employee_id,
            task_id=task.id,
            resolved=resolved_citations,
        )

    return SurfaceActionResponse(
        surface_id=surface.surface_id,
        status=target_status,
        already_handled=False,
        delivered_via=delivered_via,
        triggered_task_id=str(task.id),
    )
