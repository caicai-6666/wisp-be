"""文字对话 SSE 流式输出、断点续传与任务树只读重同步路由。"""

from __future__ import annotations

from collections.abc import AsyncIterator

from agent_core.sessions import ReplayUnavailableError
from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import StreamingResponse

from app.agent.runtime import WispAgentManager
from app.repository.employee import EmployeeRepository
from app.schema import ChatStreamRequest, TreeNodeResponse, TreeViewResponse
from app.service.artifact import ArtifactService
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.errors import ResourceNotFoundError

router = APIRouter(prefix="/chat", tags=["chat"])


async def _sse_generator(task: object, *, after_sequence: int) -> AsyncIterator[str]:
    try:
        async for event in task.events(after_sequence=after_sequence):  # type: ignore[attr-defined]
            yield event.sse()
    except ReplayUnavailableError:
        yield (
            'event: resync\ndata: {"code":"replay_unavailable",'
            '"message":"事件序号已超出重放窗口，请调用 GET /chat/tree 重新同步。"}\n\n'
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
    artifact_service: ArtifactService = request.app.state.artifact_service
    agent_manager: WispAgentManager = request.app.state.agent_manager

    employee = await employee_repo.get_by_id(current.employee_id)
    if employee is None:
        raise ResourceNotFoundError("employee_not_found", "当前员工记录不存在。")

    attachments, supplemental = await artifact_service.build_message_attachments_for_ids(
        current.employee_id,
        payload.artifact_ids,
    )
    task = await agent_manager.submit_user_message(
        employee,
        message=payload.message,
        channel=payload.channel,
        attachments=attachments,
        supplemental=supplemental,
        merge_with_previous=payload.merge_with_previous,
    )
    return StreamingResponse(
        _sse_generator(task, after_sequence=0),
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
            )
            for n in tree.nodes
        ],
    )
