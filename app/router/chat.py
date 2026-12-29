"""文字对话 SSE 流式输出、断点续传与任务树只读重同步路由。"""

from __future__ import annotations

from collections.abc import AsyncIterator

from agent_core.sessions import ReplayUnavailableError
from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import StreamingResponse

from app.agent.wisp import WispAgentManager
from app.repository.employee import EmployeeRepository
from app.schema import ChatStreamRequest, TreeNodeResponse, TreeViewResponse, TurnCitationResponse
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.errors import ResourceNotFoundError
from app.service.reference import ExternalReferenceService

router = APIRouter(prefix="/chat", tags=["chat"])


async def _sse_generator(
    task: object,
    *,
    after_sequence: int,
    employee_id: str | None = None,
    client_event_hub: object | None = None,
) -> AsyncIterator[str]:
    task_id = str(getattr(task, "id", ""))
    try:
        async for event in task.events(after_sequence=after_sequence):  # type: ignore[attr-defined]
            if (
                client_event_hub is not None
                and employee_id
                and getattr(event, "type", None) == "progress"
            ):
                data = getattr(event, "data", {}) or {}
                client_event_hub.publish_progress(  # type: ignore[attr-defined]
                    employee_id,
                    task_id=task_id,
                    channel="text",
                    progress_type=str(data.get("type") or "thinking"),
                    message=str(data.get("message") or "正在思考"),
                    active=True,
                )
            yield event.sse()
    except ReplayUnavailableError:
        yield (
            'event: resync\ndata: {"code":"replay_unavailable",'
            '"message":"事件序号已超出重放窗口，请调用 GET /chat/tree 重新同步。"}\n\n'
        )
    finally:
        if client_event_hub is not None and employee_id and task_id:
            client_event_hub.publish_progress(  # type: ignore[attr-defined]
                employee_id,
                task_id=task_id,
                channel="text",
                progress_type="thinking",
                message="正在思考",
                active=False,
            )


def _resolve_after_sequence(after_sequence: int, last_event_id: str | None) -> int:
    if last_event_id and last_event_id.strip().isdigit():
        return max(after_sequence, int(last_event_id.strip()))
    return after_sequence


@router.post("/stream")
async def stream_chat(
    payload: ChatStreamRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> StreamingResponse:
    """向当前可信主人 Wisp 提交消息并返回 SSE 公开事件流。"""
    employee_repo: EmployeeRepository = request.app.state.employee_repo
    reference_service: ExternalReferenceService = request.app.state.reference_service
    agent_manager: WispAgentManager = request.app.state.agent_manager

    employee = await employee_repo.get_by_id(current.employee_id)
    if employee is None:
        raise ResourceNotFoundError("employee_not_found", "当前员工记录不存在。")

    resolved = await reference_service.resolve_and_build_chat_citations(
        current.employee_id,
        artifact_ids=payload.artifact_ids,
        note_ids=payload.note_ids,
        relay_ids=payload.relay_ids,
    )
    task = await agent_manager.submit_user_message(
        employee,
        message=payload.message,
        channel=payload.channel,
        thinking_effort=payload.thinking_effort,
        attachments=resolved.attachments,
        supplemental=resolved.supplemental,
        merge_with_previous=payload.merge_with_previous,
    )
    await reference_service.record_chat_turn_and_external_refs(
        current.employee_id,
        task_id=task.id,
        resolved=resolved,
    )
    return StreamingResponse(
        _sse_generator(
            task,
            after_sequence=0,
            employee_id=current.employee_id,
            client_event_hub=getattr(request.app.state, "client_event_hub", None),
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/tasks/{task_id}/stream")
async def resume_task_stream(
    task_id: str,
    request: Request,
    after_sequence: int = Query(default=0, ge=0),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> StreamingResponse:
    """按 sequence / Last-Event-ID 断点续传本人任务 SSE 流。"""
    agent_manager: WispAgentManager = request.app.state.agent_manager
    task = agent_manager.get_task_for_owner(
        owner_employee_id=current.employee_id,
        task_id=task_id,
    )
    if task is None:
        raise ResourceNotFoundError("task_not_found", "任务不存在或无权限访问。")
    cursor = _resolve_after_sequence(after_sequence, last_event_id)
    return StreamingResponse(
        _sse_generator(task, after_sequence=cursor),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/tree", response_model=TreeViewResponse)
async def get_chat_tree(
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> TreeViewResponse:
    """返回本人个人 Wisp 任务树只读快照（用于断线重同步）。"""
    employee_repo: EmployeeRepository = request.app.state.employee_repo
    reference_service: ExternalReferenceService = request.app.state.reference_service
    agent_manager: WispAgentManager = request.app.state.agent_manager
    employee = await employee_repo.get_by_id(current.employee_id)
    if employee is None:
        raise ResourceNotFoundError("employee_not_found", "当前员工记录不存在。")
    tree = await agent_manager.get_tree_view(employee)
    if tree is None:
        return TreeViewResponse(
            tree_id=employee.wisp_tree_id,
            head=None,
            active=None,
            workspace_retention="latest",
            nodes=[],
        )
    citations_by_task = await reference_service.resolve_citations_for_tasks(
        current.employee_id,
        task_ids=[n.id for n in tree.nodes],
    )
    return TreeViewResponse(
        tree_id=tree.tree_id,
        head=tree.head,
        active=tree.active,
        workspace_retention=tree.workspace_retention,
        nodes=[
            TreeNodeResponse(
                id=n.id,
                parent_id=n.parent_id,
                source=n.source,
                status=n.status,
                question=n.question,
                answer=n.answer,
                rounds=n.rounds,
                citations=[
                    TurnCitationResponse(
                        ref_type=c.ref_type,
                        ref_id=c.ref_id,
                        available=c.available,
                        title=c.title,
                        owner_display_name=c.owner_display_name,
                        status=c.status,
                    )
                    for c in citations_by_task.get(n.id, ())
                ],
            )
            for n in tree.nodes
        ],
    )
