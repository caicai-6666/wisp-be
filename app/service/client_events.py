"""进程内轻量实时事件中心（ClientEventHub）与端侧活跃卡片生命周期管理。"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from app.model import new_uuid_v4

SurfaceKind = Literal[
    "request_upload",
    "show_artifact",
]
SurfaceSource = Literal["finish_task"]
SurfaceStatus = Literal["open", "completed", "dismissed", "superseded", "expired"]
ProgressChannel = Literal["voice", "text"]

_QueueMessage = tuple[str, dict[str, Any]] | None


@dataclass
class ActiveSurface:
    """每员工同屏唯一活跃焦点卡片状态（不含 Guidance Box 或内部运行秘密）。"""

    surface_id: str
    employee_id: str
    kind: SurfaceKind
    payload: dict[str, Any]
    task_id: str | None
    source: SurfaceSource
    created_at: datetime
    expires_at: datetime
    status: SurfaceStatus = "open"

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "surface_id": self.surface_id,
            "kind": self.kind,
            "task_id": self.task_id,
            "source": self.source,
            "created_at": self.created_at.astimezone(timezone.utc).isoformat(),
            "expires_at": self.expires_at.astimezone(timezone.utc).isoformat(),
            "payload": deepcopy(self.payload),
        }


@dataclass
class EventSubscription:
    """单个 SSE 连接订阅句柄（含初始 ready 快照、有界事件队列与终止标记）。"""

    queue: asyncio.Queue[_QueueMessage]
    ready_payload: dict[str, Any]
    evicted_reason: str | None = None
    closed_by_hub: bool = False


@dataclass
class _EmployeeEventState:
    subscribers: dict[asyncio.Queue[_QueueMessage], tuple[str | None, EventSubscription, int]] = field(
        default_factory=dict
    )
    next_sub_seq: int = 0
    active_surface: ActiveSurface | None = None
    history: OrderedDict[str, ActiveSurface] = field(default_factory=OrderedDict)


def _enqueue_drop_oldest(queue: asyncio.Queue[_QueueMessage], message: _QueueMessage) -> None:
    if queue.full():
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
    try:
        queue.put_nowait(message)
    except asyncio.QueueFull:
        pass


class ClientEventHub:
    """按 employee_id 隔离管理实时 SSE 订阅队列、活跃焦点卡片与幂等历史记录。"""

    def __init__(
        self,
        *,
        default_ttl_seconds: int = 900,
        queue_maxsize: int = 128,
        history_limit: int = 32,
        heartbeat_seconds: float = 20.0,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self._default_ttl_seconds = max(1, int(default_ttl_seconds))
        self._queue_maxsize = max(4, int(queue_maxsize))
        self._history_limit = max(4, int(history_limit))
        self._heartbeat_seconds = max(0.05, float(heartbeat_seconds))
        self._clock = clock
        self._states: dict[str, _EmployeeEventState] = {}
        self._closed = False

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def heartbeat_seconds(self) -> float:
        return self._heartbeat_seconds

    def current_subscriber_seq(self, employee_id: str) -> int:
        state = self._states.get(employee_id)
        return state.next_sub_seq if state is not None else 0

    def _state_for(self, employee_id: str) -> _EmployeeEventState:
        state = self._states.get(employee_id)
        if state is None:
            state = _EmployeeEventState()
            self._states[employee_id] = state
        return state

    def _expire_if_needed(self, state: _EmployeeEventState, *, now: datetime | None = None) -> None:
        active = state.active_surface
        if active is None:
            return
        current = now or self._clock()
        if active.status != "open":
            state.active_surface = None
            return
        if active.expires_at <= current:
            active.status = "expired"
            state.active_surface = None

    def _record_history(self, state: _EmployeeEventState, surface: ActiveSurface) -> None:
        state.history[surface.surface_id] = surface
        state.history.move_to_end(surface.surface_id)
        while len(state.history) > self._history_limit:
            state.history.popitem(last=False)

    def _broadcast(self, state: _EmployeeEventState, event_name: str, payload: dict[str, Any]) -> None:
        message: _QueueMessage = (event_name, deepcopy(payload))
        for q in list(state.subscribers):
            _enqueue_drop_oldest(q, message)

    @asynccontextmanager
    async def subscribe(
        self,
        employee_id: str,
        *,
        session_hash: str | None = None,
    ) -> AsyncIterator[EventSubscription]:
        now = self._clock()
        state = self._state_for(employee_id)
        self._expire_if_needed(state, now=now)
        active = state.active_surface
        ready_payload = {
            "server_time": now.astimezone(timezone.utc).isoformat(),
            "active_surface": active.to_public_dict() if active is not None else None,
        }
        queue: asyncio.Queue[_QueueMessage] = asyncio.Queue(maxsize=self._queue_maxsize)
        sub = EventSubscription(queue=queue, ready_payload=ready_payload)
        if self._closed:
            sub.closed_by_hub = True
            _enqueue_drop_oldest(queue, None)
        else:
            state.next_sub_seq += 1
            state.subscribers[queue] = (session_hash, sub, state.next_sub_seq)
        try:
            yield sub
        finally:
            state.subscribers.pop(queue, None)

    def evict_sessions(
        self,
        employee_id: str,
        *,
        exclude_session_hash: str | None = None,
        only_session_hash: str | None = None,
        max_subscriber_seq: int | None = None,
        reason: Literal["session_replaced", "logged_out"] = "session_replaced",
    ) -> int:
        """向匹配会话的活跃 SSE 订阅投递 session.replaced 与结束哨兵并立即摘除。"""
        state = self._states.get(employee_id)
        if state is None or not state.subscribers:
            return 0
        evicted = 0
        for q, (sub_hash, sub, sub_seq) in list(state.subscribers.items()):
            if max_subscriber_seq is not None and sub_seq > max_subscriber_seq:
                continue
            if exclude_session_hash is not None and sub_hash == exclude_session_hash:
                continue
            if only_session_hash is not None and sub_hash != only_session_hash:
                continue
            sub.evicted_reason = reason
            state.subscribers.pop(q, None)
            while True:
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    break
            with suppress(asyncio.QueueFull):
                q.put_nowait(("session.replaced", {"reason": reason}))
            with suppress(asyncio.QueueFull):
                q.put_nowait(None)
            evicted += 1
        return evicted

    def publish_progress(
        self,
        employee_id: str,
        *,
        task_id: str,
        channel: ProgressChannel,
        progress_type: str,
        message: str,
        active: bool = True,
    ) -> None:
        if self._closed:
            return
        state = self._states.get(employee_id)
        if state is None or not state.subscribers:
            return
        self._broadcast(
            state,
            "progress",
            {
                "task_id": task_id,
                "channel": channel,
                "type": progress_type,
                "message": message,
                "active": bool(active),
            },
        )

    def open_surface(
        self,
        employee_id: str,
        *,
        kind: SurfaceKind,
        payload: dict[str, Any],
        task_id: str | None = None,
        source: SurfaceSource = "finish_task",
        ttl_seconds: int | None = None,
        surface_id: str | None = None,
    ) -> ActiveSurface:
        now = self._clock()
        state = self._state_for(employee_id)
        self._expire_if_needed(state, now=now)
        prev = state.active_surface
        if prev is not None and prev.status == "open":
            prev.status = "superseded"
            state.active_surface = None
        ttl = self._default_ttl_seconds if ttl_seconds is None else max(1, int(ttl_seconds))
        surface = ActiveSurface(
            surface_id=surface_id or new_uuid_v4(),
            employee_id=employee_id,
            kind=kind,
            payload=deepcopy(payload),
            task_id=task_id,
            source=source,
            created_at=now,
            expires_at=now + timedelta(seconds=ttl),
            status="open",
        )
        state.active_surface = surface
        self._record_history(state, surface)
        if not self._closed:
            self._broadcast(state, "ui.surface", surface.to_public_dict())
        return surface

    def dismiss_surface(
        self,
        employee_id: str,
        *,
        surface_id: str | None = None,
        reason: str = "dismissed",
    ) -> bool:
        state = self._states.get(employee_id)
        if state is None:
            return False
        self._expire_if_needed(state)
        active = state.active_surface
        if active is None:
            return False
        if surface_id is not None and active.surface_id != surface_id:
            return False
        active.status = "dismissed"
        state.active_surface = None
        if not self._closed:
            self._broadcast(state, "ui.dismiss", {"surface_id": active.surface_id, "reason": reason})
        return True

    def dismiss_by_resource(
        self,
        employee_id: str,
        *,
        kind: SurfaceKind,
        resource_key: str,
        resource_id: str,
        reason: str,
    ) -> bool:
        state = self._states.get(employee_id)
        if state is None:
            return False
        self._expire_if_needed(state)
        active = state.active_surface
        if active is None or active.kind != kind:
            return False
        if str(active.payload.get(resource_key) or "") != resource_id:
            return False
        active.status = "dismissed"
        state.active_surface = None
        if not self._closed:
            self._broadcast(state, "ui.dismiss", {"surface_id": active.surface_id, "reason": reason})
        return True

    def dismiss_by_resource_all(
        self,
        *,
        kind: SurfaceKind,
        resource_key: str,
        resource_id: str,
        reason: str,
        exclude_employee_id: str | None = None,
    ) -> int:
        count = 0
        for emp_id in list(self._states):
            if exclude_employee_id is not None and emp_id == exclude_employee_id:
                continue
            if self.dismiss_by_resource(
                emp_id,
                kind=kind,
                resource_key=resource_key,
                resource_id=resource_id,
                reason=reason,
            ):
                count += 1
        return count

    def dismiss_by_task(
        self,
        employee_id: str,
        *,
        task_id: str,
        reason: str = "interrupted",
    ) -> bool:
        state = self._states.get(employee_id)
        if state is None:
            return False
        self._expire_if_needed(state)
        active = state.active_surface
        if active is None or active.task_id != task_id:
            return False
        active.status = "dismissed"
        state.active_surface = None
        if not self._closed:
            self._broadcast(state, "ui.dismiss", {"surface_id": active.surface_id, "reason": reason})
        return True

    def get_surface_for_owner(self, employee_id: str, surface_id: str) -> ActiveSurface | None:
        state = self._states.get(employee_id)
        if state is None:
            return None
        self._expire_if_needed(state)
        surface = state.history.get(surface_id)
        if surface is None and state.active_surface is not None and state.active_surface.surface_id == surface_id:
            surface = state.active_surface
        if surface is None or surface.employee_id != employee_id:
            return None
        return surface

    def mark_surface_handled(
        self,
        employee_id: str,
        surface_id: str,
        *,
        status: Literal["completed", "dismissed"],
        dismiss_reason: str,
    ) -> tuple[ActiveSurface | None, bool]:
        """原子校验并关闭卡片：返回 (surface, already_handled)，未知/越权返回 (None, False)。"""
        state = self._states.get(employee_id)
        if state is None:
            return None, False
        self._expire_if_needed(state)
        surface = state.history.get(surface_id)
        if surface is None and state.active_surface is not None and state.active_surface.surface_id == surface_id:
            surface = state.active_surface
        if surface is None or surface.employee_id != employee_id:
            return None, False
        if surface.status != "open":
            return surface, True
        surface.status = status
        if state.active_surface is not None and state.active_surface.surface_id == surface_id:
            state.active_surface = None
        if not self._closed:
            self._broadcast(state, "ui.dismiss", {"surface_id": surface.surface_id, "reason": dismiss_reason})
        return surface, False

    def close(self) -> None:
        self._closed = True
        for state in list(self._states.values()):
            for q, (_sub_hash, sub, _sub_seq) in list(state.subscribers.items()):
                sub.closed_by_hub = True
                _enqueue_drop_oldest(q, None)
