"""跨同事 Wisp 协同服务层：花名册检索、密封原件防外泄守卫、视图绑定门禁与真实投递回执。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from app.config.wisp import WispPolicySettings
from app.model import (
    OutboundRelayIntent,
    RelayRecord,
    RelayStatus,
    VoiceReminderClaimResult,
)
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository

from .errors import (
    BusinessPolicyError,
    InvalidInputError,
    ResourceNotFoundError,
    map_repository_error,
)

if TYPE_CHECKING:
    from .artifact import ArtifactService
    from .reference import ExternalReferenceService

RelayAction = Literal["reply_direct", "request_owner_review", "reply_after_confirm", "close"]
OutboundDispatchCallback = Callable[[RelayRecord], Awaitable[bool]]
ReceiptDispatchCallback = Callable[[RelayRecord, str], Awaitable[bool]]
OwnerNoticeDispatchCallback = Callable[[RelayRecord], Awaitable[bool]]
PendingReviewCallback = Callable[[RelayRecord], Awaitable[None]]


@dataclass(frozen=True)
class ColleagueCandidate:
    employee_id: str
    display_name: str
    department: str
    title: str
    status: str
    match_reason: str


@dataclass(frozen=True)
class RelayListItem:
    relay: RelayRecord
    counterpart_name: str


@dataclass(frozen=True)
class RelayResolutionOutcome:
    """区分数据库提交成功（函数返回）与异步投递结果（delivered）。"""

    relay: RelayRecord
    no_change: bool
    delivered: bool
    owner_notice_delivered: bool | None = None


class RelayService:
    """收口花名册查找、主动出站、防泄漏守卫、resolve_relay 强门禁与语音提醒单次抢占。"""

    def __init__(
        self,
        employee_repo: EmployeeRepository,
        relay_repo: RelayRepository,
        *,
        policy: WispPolicySettings,
        artifact_service: ArtifactService | None = None,
        reference_service: ExternalReferenceService | None = None,
    ) -> None:
        self._employee_repo = employee_repo
        self._relay_repo = relay_repo
        self._policy = policy
        self._artifact_service = artifact_service
        self._reference_service = reference_service
        self._on_outbound_relay: OutboundDispatchCallback | None = None
        self._on_relay_reply_receipt: ReceiptDispatchCallback | None = None
        self._on_owner_direct_reply_notice: OwnerNoticeDispatchCallback | None = None
        self._on_pending_owner_review: PendingReviewCallback | None = None

    def bind_callbacks(
        self,
        *,
        on_outbound_relay: OutboundDispatchCallback | None = None,
        on_relay_reply_receipt: ReceiptDispatchCallback | None = None,
        on_owner_direct_reply_notice: OwnerNoticeDispatchCallback | None = None,
        on_pending_owner_review: PendingReviewCallback | None = None,
    ) -> None:
        """在组合根装配完成后绑定真实异步信箱与语音提醒回调。"""
        self._on_outbound_relay = on_outbound_relay
        self._on_relay_reply_receipt = on_relay_reply_receipt
        self._on_owner_direct_reply_notice = on_owner_direct_reply_notice
        self._on_pending_owner_review = on_pending_owner_review

    async def _assert_no_sealed_artifact_leak(
        self,
        owner_employee_id: str,
        *,
        texts: Sequence[str],
        cited_ids: Sequence[str] = (),
    ) -> None:
        """程序级守卫：严禁隐藏（private）或敏感原件的 ID 或正文片段随跨同事协同外泄。"""
        if self._artifact_service is None:
            return
        combined_text = "\n".join(t for t in texts if t)
        if not combined_text and not cited_ids:
            return
        fingerprints = await self._artifact_service.list_sealed_artifact_fingerprints(owner_employee_id)
        for artifact_id, snippets in fingerprints:
            if artifact_id in cited_ids or (combined_text and artifact_id in combined_text):
                raise BusinessPolicyError(
                    "sealed_artifact_forbidden",
                    "检测到隐藏或敏感原件引用，已阻止跨同事转发。",
                )
            for snippet in snippets:
                if snippet and snippet in combined_text:
                    raise BusinessPolicyError(
                        "sealed_artifact_forbidden",
                        "检测到隐藏或敏感原件正文片段，已阻止跨同事转发。",
                    )

    async def find_colleagues(
        self,
        owner_employee_id: str,
        *,
        query: str,
        department: str | None = None,
        limit: int = 20,
    ) -> tuple[list[ColleagueCandidate], bool]:
        try:
            records = await self._employee_repo.search_active_colleagues(
                query=query,
                exclude_employee_id=owner_employee_id,
                department=department,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        kw = query.strip()
        candidates: list[ColleagueCandidate] = []
        for rec in records:
            if kw in rec.display_name:
                reason = "姓名匹配"
            elif any(kw in alias for alias in rec.aliases):
                reason = "别名匹配"
            elif kw in rec.department:
                reason = "部门匹配"
            else:
                reason = "岗位匹配"
            candidates.append(
                ColleagueCandidate(
                    employee_id=rec.employee_id,
                    display_name=rec.display_name,
                    department=rec.department,
                    title=rec.title,
                    status=rec.status,
                    match_reason=reason,
                )
            )
        return candidates, len(candidates) > 1

    async def send_outbound_relay(
        self,
        owner_employee_id: str,
        *,
        to_employee_id: str,
        intent: OutboundRelayIntent,
        summary: str,
        expected_items: Sequence[str] = (),
        no_reply_needed: bool | None = None,
        correlation_id: str | None = None,
        parent_relay_id: str | None = None,
        cited_artifact_ids: Sequence[str] = (),
    ) -> tuple[RelayRecord, bool]:
        await self._assert_no_sealed_artifact_leak(
            owner_employee_id,
            texts=(summary, *expected_items),
            cited_ids=cited_artifact_ids,
        )
        resolved_no_reply = (intent == "notify") if no_reply_needed is None else bool(no_reply_needed)
        try:
            record = await self._relay_repo.create_outbound(
                owner_employee_id=owner_employee_id,
                to_employee_id=to_employee_id,
                intent=intent,
                summary=summary,
                expected_items=expected_items,
                no_reply_needed=resolved_no_reply,
                correlation_id=correlation_id,
                parent_relay_id=parent_relay_id,
                cited_artifact_ids=cited_artifact_ids,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

        # 事务提交后才为接收方记录引荐的同事公开原件指针（不影响事务提交或主响应）。
        if self._reference_service is not None and record.cited_artifact_ids:
            try:
                await self._reference_service.record_relay_received_references(
                    recipient_employee_id=record.to_employee_id,
                    cited_artifact_ids=record.cited_artifact_ids,
                    cited_note_ids=(),
                )
            except Exception:
                pass

        # 未绑定投递回调或回调异常/返回 False 时，必须诚实标记为未送达。
        delivered = False
        if self._on_outbound_relay is not None:
            try:
                delivered = bool(await self._on_outbound_relay(record))
            except Exception:
                delivered = False
        return record, delivered

    async def get_relay(
        self,
        owner_employee_id: str,
        *,
        relay_id: str,
    ) -> RelayListItem:
        """实时鉴权读取单条本人参与的协同记录（含 closed 态），非参与方返回 404。"""
        try:
            rec = await self._relay_repo.get_for_owner(
                owner_employee_id=owner_employee_id,
                relay_id=relay_id,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
        if rec is None:
            raise ResourceNotFoundError("relay_not_found", "协同记录不存在或无权限访问。")
        other_id = rec.from_employee_id if rec.to_employee_id == owner_employee_id else rec.to_employee_id
        other = await self._employee_repo.get_by_id(other_id)
        return RelayListItem(relay=rec, counterpart_name=other.display_name if other is not None else "未知同事")

    async def list_relays(
        self,
        owner_employee_id: str,
        *,
        status_filter: RelayStatus | None = None,
        direction: Literal["inbound", "outbound", "all"] = "all",
        limit: int = 50,
    ) -> list[RelayListItem]:
        try:
            records = await self._relay_repo.list_for_owner(
                owner_employee_id=owner_employee_id,
                status_filter=status_filter,
                direction=direction,
                limit=limit,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

        name_cache: dict[str, str] = {}
        items: list[RelayListItem] = []
        for rec in records:
            other_id = rec.from_employee_id if rec.to_employee_id == owner_employee_id else rec.to_employee_id
            if other_id not in name_cache:
                other = await self._employee_repo.get_by_id(other_id)
                name_cache[other_id] = other.display_name if other is not None else "未知同事"
            items.append(RelayListItem(relay=rec, counterpart_name=name_cache[other_id]))
        return items

    async def count_relays(
        self,
        owner_employee_id: str,
        *,
        status_filter: RelayStatus | None = None,
        direction: Literal["inbound", "outbound", "all"] = "all",
    ) -> int:
        try:
            return await self._relay_repo.count_for_owner(
                owner_employee_id=owner_employee_id,
                status_filter=status_filter,
                direction=direction,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc

    async def resolve_relay(
        self,
        owner_employee_id: str,
        *,
        relay_id: str,
        action: RelayAction,
        reply_summary: str | None = None,
        cited_note_ids: Sequence[str] = (),
        cited_artifact_ids: Sequence[str] = (),
        expected_version: int | None = None,
        restricted_relay_id: str | None = None,
    ) -> RelayResolutionOutcome:
        """统一收口回复与关闭门禁：强制视图绑定、防泄漏守卫、引用锁校验与真实投递回执。"""
        if restricted_relay_id is not None and relay_id != restricted_relay_id:
            raise BusinessPolicyError(
                "relay_scope_mismatch",
                "当前受限评估视图仅允许处理绑定的协同记录。",
            )
        if action == "reply_direct" and (restricted_relay_id is None or restricted_relay_id != relay_id):
            raise BusinessPolicyError(
                "direct_reply_restricted_only",
                "直接回复仅允许在绑定当前协同的受限评估视图中执行；主会话请等待主人明确确认后使用 reply_after_confirm。",
            )
        if action == "reply_after_confirm" and restricted_relay_id is not None:
            raise BusinessPolicyError(
                "confirm_reply_main_only",
                "确认后回复仅允许在主人主会话或确认接口中执行。",
            )
        if action == "close" and restricted_relay_id is not None:
            raise BusinessPolicyError(
                "close_main_only",
                "关闭协同仅允许在主人主会话或关闭接口中执行。",
            )
        if cited_artifact_ids and action not in {"reply_direct", "reply_after_confirm"}:
            raise BusinessPolicyError(
                "cited_artifacts_not_allowed_for_action",
                "仅 reply_direct 与 reply_after_confirm 动作允许携带 cited_artifact_ids，请移除后重试。",
            )
        if action in {"reply_direct", "reply_after_confirm"}:
            if not reply_summary or not reply_summary.strip():
                raise InvalidInputError("reply_summary_required", "回复动作必须提供脱敏 reply_summary。")
        # 受限直答严禁读取任何附件或原件文件（隐藏/敏感原件守卫已前置到 shareable 笔记、主树发信与确认回复边界）。
        if action == "reply_after_confirm":
            await self._assert_no_sealed_artifact_leak(
                owner_employee_id,
                texts=(reply_summary or "",),
                cited_ids=(*cited_note_ids, *cited_artifact_ids),
            )

        try:
            resolved_version = expected_version
            if resolved_version is None:
                existing = await self._relay_repo.get_for_owner(
                    owner_employee_id=owner_employee_id,
                    relay_id=relay_id,
                )
                if existing is None:
                    raise ResourceNotFoundError("relay_not_found", "协同记录不存在或无权限操作。")
                if action == "close" and existing.status == "closed":
                    return RelayResolutionOutcome(relay=existing, no_change=True, delivered=True)
                resolved_version = existing.version

            if action == "reply_direct":
                updated = await self._relay_repo.resolve_direct_reply(
                    owner_employee_id=owner_employee_id,
                    relay_id=relay_id,
                    expected_version=resolved_version,
                    reply_summary=reply_summary or "",
                    cited_note_ids=cited_note_ids,
                    cited_artifact_ids=cited_artifact_ids,
                )
                relay, no_change = updated, False
            elif action == "request_owner_review":
                updated = await self._relay_repo.request_owner_review(
                    owner_employee_id=owner_employee_id,
                    relay_id=relay_id,
                    expected_version=resolved_version,
                )
                relay, no_change = updated, False
            elif action == "reply_after_confirm":
                updated = await self._relay_repo.resolve_after_owner_confirm(
                    owner_employee_id=owner_employee_id,
                    relay_id=relay_id,
                    expected_version=resolved_version,
                    reply_summary=reply_summary or "",
                    cited_note_ids=cited_note_ids,
                    cited_artifact_ids=cited_artifact_ids,
                )
                relay, no_change = updated, False
            elif action == "close":
                repo_res = await self._relay_repo.close(
                    owner_employee_id=owner_employee_id,
                    relay_id=relay_id,
                    expected_version=resolved_version,
                )
                relay, no_change = repo_res.relay, repo_res.no_change
            else:
                raise InvalidInputError("invalid_relay_action", f"不支持的协同动作：{action}")
        except Exception as exc:
            raise map_repository_error(exc) from exc

        delivered = True
        owner_notice_delivered: bool | None = None
        # 事务提交成功后才允许外发回执或触发待确认提醒，确保回滚零外发。
        if not no_change:
            if (
                self._reference_service is not None
                and action in {"reply_direct", "reply_after_confirm"}
                and (relay.cited_artifact_ids or relay.cited_note_ids)
            ):
                try:
                    await self._reference_service.record_relay_received_references(
                        recipient_employee_id=relay.from_employee_id,
                        cited_artifact_ids=relay.cited_artifact_ids,
                        cited_note_ids=relay.cited_note_ids,
                    )
                except Exception:
                    pass
            if action in {"reply_direct", "reply_after_confirm", "close"}:
                delivered = False
                if self._on_relay_reply_receipt is not None:
                    try:
                        delivered = bool(await self._on_relay_reply_receipt(relay, owner_employee_id))
                    except Exception:
                        delivered = False
                if action == "reply_direct":
                    owner_notice_delivered = False
                    if self._on_owner_direct_reply_notice is not None:
                        try:
                            owner_notice_delivered = bool(await self._on_owner_direct_reply_notice(relay))
                        except Exception:
                            owner_notice_delivered = False
            elif action == "request_owner_review" and self._on_pending_owner_review is not None:
                try:
                    await self._on_pending_owner_review(relay)
                except Exception:
                    pass
        return RelayResolutionOutcome(
            relay=relay,
            no_change=no_change,
            delivered=delivered,
            owner_notice_delivered=owner_notice_delivered,
        )

    async def claim_voice_reminder(
        self,
        owner_employee_id: str,
        *,
        correlation_id: str,
        relay_id: str,
        expected_version: int,
        pre_update_check: Callable[[], bool] | None = None,
    ) -> VoiceReminderClaimResult:
        try:
            return await self._relay_repo.claim_voice_reminder(
                owner_employee_id=owner_employee_id,
                correlation_id=correlation_id,
                relay_id=relay_id,
                expected_version=expected_version,
                voice_proactive_enabled=self._policy.voice_proactive_enabled,
                pre_update_check=pre_update_check,
            )
        except Exception as exc:
            raise map_repository_error(exc) from exc
