"""跨同事协同列表、主人确认回复与关闭路由。"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from app.model import RelayStatus
from app.schema import (
    CloseRelayRequest,
    ConfirmReplyRelayRequest,
    RelayResponse,
    ResolveRelayResponse,
)
from app.service.auth import AuthenticatedEmployee, get_current_employee
from app.service.errors import ResourceNotFoundError
from app.service.reference import ExternalReferenceService
from app.service.relay import RelayListItem, RelayService

router = APIRouter(prefix="/relays", tags=["relays"])


def _to_response(item: RelayListItem, *, owner_employee_id: str) -> RelayResponse:
    relay = item.relay
    direction = "inbound" if relay.to_employee_id == owner_employee_id else "outbound"
    return RelayResponse(
        relay_id=relay.relay_id,
        correlation_id=relay.correlation_id,
        parent_relay_id=relay.parent_relay_id,
        counterpart_name=item.counterpart_name,
        direction=direction,
        intent=relay.intent,
        hop_count=relay.hop_count,
        no_reply_needed=relay.no_reply_needed,
        status=relay.status,
        summary=relay.summary,
        expected_items=list(relay.expected_items),
        reply_summary=relay.reply_summary,
        cited_note_ids=list(relay.cited_note_ids),
        cited_artifact_ids=list(relay.cited_artifact_ids),
        owner_notified_at=relay.owner_notified_at,
        voice_reminded_at=relay.voice_reminded_at,
        version=relay.version,
        created_at=relay.created_at,
        updated_at=relay.updated_at,
    )


@router.get("", response_model=list[RelayResponse])
async def list_relays(
    request: Request,
    status_filter: RelayStatus | None = Query(default=None),
    direction: Literal["inbound", "outbound", "all"] = Query(default="all"),
    limit: int = Query(default=50, ge=1, le=200),
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> list[RelayResponse]:
    """查询本人协同列表；未传 status_filter 默认排除 closed，显式传入可查询 closed。"""
    service: RelayService = request.app.state.relay_service
    items = await service.list_relays(
        current.employee_id,
        status_filter=status_filter,
        direction=direction,
        limit=limit,
    )
    return [_to_response(item, owner_employee_id=current.employee_id) for item in items]


@router.get("/{relay_id}", response_model=RelayResponse)
async def get_relay(
    relay_id: str,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> RelayResponse:
    """实时鉴权读取单条本人参与的协同记录（含 closed 态）；非参与方返回 404 并懒清理旧指针。"""
    service: RelayService = request.app.state.relay_service
    ref_service: ExternalReferenceService = request.app.state.reference_service
    try:
        item = await service.get_relay(current.employee_id, relay_id=relay_id)
    except ResourceNotFoundError:
        await ref_service.delete_reference_silent(
            current.employee_id,
            ref_type="relay",
            ref_id=relay_id,
        )
        raise
    return _to_response(item, owner_employee_id=current.employee_id)


@router.post("/{relay_id}/confirm-reply", response_model=ResolveRelayResponse)
async def confirm_reply_relay(
    relay_id: str,
    payload: ConfirmReplyRelayRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ResolveRelayResponse:
    """主人明确确认后回复 pending_owner_review 协同记录。"""
    service: RelayService = request.app.state.relay_service
    result = await service.resolve_relay(
        current.employee_id,
        relay_id=relay_id,
        action="reply_after_confirm",
        reply_summary=payload.reply_summary,
        cited_note_ids=payload.cited_note_ids,
        cited_artifact_ids=payload.cited_artifact_ids,
        expected_version=payload.expected_version,
        restricted_relay_id=None,
    )
    # 查对方姓名用于响应展示。
    other_id = (
        result.relay.from_employee_id
        if result.relay.to_employee_id == current.employee_id
        else result.relay.to_employee_id
    )
    other = await request.app.state.employee_repo.get_by_id(other_id)
    name = other.display_name if other is not None else "未知同事"
    return ResolveRelayResponse(
        relay=_to_response(RelayListItem(relay=result.relay, counterpart_name=name), owner_employee_id=current.employee_id),
        no_change=result.no_change,
    )


@router.post("/{relay_id}/close", response_model=ResolveRelayResponse)
async def close_relay(
    relay_id: str,
    payload: CloseRelayRequest,
    request: Request,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> ResolveRelayResponse:
    """关闭本人参与的协同记录（已关闭幂等返回 no_change=true）。"""
    service: RelayService = request.app.state.relay_service
    result = await service.resolve_relay(
        current.employee_id,
        relay_id=relay_id,
        action="close",
        expected_version=payload.expected_version,
        restricted_relay_id=None,
    )
    other_id = (
        result.relay.from_employee_id
        if result.relay.to_employee_id == current.employee_id
        else result.relay.to_employee_id
    )
    other = await request.app.state.employee_repo.get_by_id(other_id)
    name = other.display_name if other is not None else "未知同事"
    return ResolveRelayResponse(
        relay=_to_response(RelayListItem(relay=result.relay, counterpart_name=name), owner_employee_id=current.employee_id),
        no_change=result.no_change,
    )
