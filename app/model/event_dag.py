"""事件链显式因果 DAG 确定性硬贴、6 条合理性硬门禁、Kahn 拓扑深度与骨架渲染器。"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .entities import (
    EventEdgeInput,
    EventEdgeLinkBasis,
    EventEdgeRecord,
    EventEdgeType,
    EventItemInput,
    EventItemRecord,
    RelayRecord,
    VALID_EVENT_EDGE_LINK_BASES,
    VALID_EVENT_EDGE_TYPES,
    WorkNoteRecord,
    ensure_utc_datetime,
    ensure_uuid_v4,
)
from .text_guard import SealedTextGuard


@dataclass(frozen=True)
class ResolvedEventDAG:
    """经过确定性硬贴与 6 条硬门禁校验后的完整事件 DAG 拓扑结果。"""

    edges: tuple[EventEdgeInput, ...]
    root_relay_ids: tuple[str, ...]
    open_tip_relay_ids: tuple[str, ...]
    node_depths: dict[str, int]
    participant_ids: tuple[str, ...]
    root_employee_ids: tuple[str, ...]
    leaf_employee_ids: tuple[str, ...]
    first_relay_at: datetime | None
    last_relay_at: datetime | None


def _dedupe_ordered(values: Sequence[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(v for v in values if v))


def _is_reverse_reply(parent: RelayRecord, child: RelayRecord) -> bool:
    return (
        child.from_employee_id == parent.to_employee_id
        and child.to_employee_id == parent.from_employee_id
    )


def _is_employee_connected(parent: RelayRecord, child: RelayRecord) -> bool:
    return child.from_employee_id in {parent.to_employee_id, parent.from_employee_id}


def _check_reasons_no_note_leak(reasons: Sequence[str], notes: Sequence[WorkNoteRecord]) -> None:
    non_empty = [r for r in reasons if r.strip()]
    if not non_empty or not notes:
        return
    guard = SealedTextGuard()
    for note in notes:
        if note.title and note.title.strip():
            guard.register_chunk(
                note.employee_id, f"{note.note_id}:title", offset=0, content_chunk=note.title
            )
        if note.description and note.description.strip():
            guard.register_chunk(
                note.employee_id, f"{note.note_id}:description", offset=0, content_chunk=note.description
            )
        if note.content and note.content.strip():
            guard.register_chunk(note.employee_id, note.note_id, offset=0, content_chunk=note.content)
    if guard.find_leak(non_empty):
        raise ValueError("边理由 reason 严禁直接照抄工作笔记原文，请改为简短脱敏说明。")


def _normalize_edge_input(raw: EventEdgeInput | EventEdgeRecord) -> EventEdgeInput:
    parent_id = ensure_uuid_v4(raw.parent_relay_id, field_name="parent_relay_id")
    child_id = ensure_uuid_v4(raw.child_relay_id, field_name="child_relay_id")
    if raw.edge_type not in VALID_EVENT_EDGE_TYPES:
        raise ValueError(f"非法 edge_type：{raw.edge_type}")
    if raw.link_basis not in VALID_EVENT_EDGE_LINK_BASES:
        raise ValueError(f"非法 link_basis：{raw.link_basis}")
    if raw.edge_type != "indirect_handoff" and raw.link_basis == "work_note_backed":
        raise ValueError("仅 indirect_handoff 允许使用 link_basis='work_note_backed' 并绑定真实工作笔记凭据。")
    evidence_id: str | None = None
    if raw.evidence_note_id is not None and str(raw.evidence_note_id).strip():
        evidence_id = ensure_uuid_v4(str(raw.evidence_note_id).strip(), field_name="evidence_note_id")
    reason = str(raw.reason or "").strip()
    if len(reason) > 200:
        raise ValueError("边理由 reason 长度不能超过 200 字符。")
    link_basis: EventEdgeLinkBasis = (
        "work_note_backed" if raw.edge_type == "indirect_handoff" else raw.link_basis
    )
    return EventEdgeInput(
        parent_relay_id=parent_id,
        child_relay_id=child_id,
        edge_type=raw.edge_type,
        link_basis=link_basis,
        evidence_note_id=evidence_id,
        reason=reason,
    )


def validate_and_resolve_event_dag(
    *,
    relays_map: Mapping[str, RelayRecord],
    existing_relay_ids: set[str] | frozenset[str] = frozenset(),
    existing_edges: Sequence[EventEdgeRecord | EventEdgeInput] = (),
    proposed_edges: Sequence[EventEdgeInput] | None = None,
    evidence_notes_map: Mapping[str, WorkNoteRecord] | None = None,
    cutoff_at: datetime | None = None,
    allow_legacy_backfill: bool = False,
    require_connected: bool = True,
    peeked_notes: Mapping[str, WorkNoteRecord] | None = None,
    sealed_guard: Any | None = None,
) -> ResolvedEventDAG:
    """执行第一层确定性硬贴 + 第二层 6 条合理性硬门禁 + Kahn 拓扑深度与活跃末端计算。"""
    if not relays_map:
        return ResolvedEventDAG((), (), (), {}, (), (), (), None, None)

    safe_cutoff = ensure_utc_datetime(cutoff_at) if cutoff_at is not None else None
    notes_map = evidence_notes_map or {}
    existing_nodes = frozenset(existing_relay_ids) & frozenset(relays_map.keys())
    all_node_ids = sorted(relays_map.keys(), key=lambda rid: (relays_map[rid].created_at, rid))

    # key=(parent_id, child_id) -> (EventEdgeInput, is_existing)
    edge_map: dict[tuple[str, str], tuple[EventEdgeInput, bool]] = {}

    for raw in existing_edges:
        norm = _normalize_edge_input(raw)
        if norm.parent_relay_id == norm.child_relay_id:
            raise ValueError(f"禁止自环边：{norm.parent_relay_id}")
        if norm.parent_relay_id not in relays_map or norm.child_relay_id not in relays_map:
            raise ValueError(f"已有边端点不在事件节点集合内：{norm.parent_relay_id}->{norm.child_relay_id}")
        key = (norm.parent_relay_id, norm.child_relay_id)
        if key in edge_map:
            existing_prev = edge_map[key][0]
            if (
                existing_prev.edge_type != norm.edge_type
                or existing_prev.evidence_note_id != norm.evidence_note_id
            ):
                raise ValueError(
                    f"已有边存在冲突定义：{norm.parent_relay_id}->{norm.child_relay_id}"
                    f"（{existing_prev.edge_type} 与 {norm.edge_type}）。"
                )
            continue
        edge_map[key] = (norm, True)

    if proposed_edges:
        proposed_seen: dict[tuple[str, str], EventEdgeInput] = {}
        for raw in proposed_edges:
            norm = _normalize_edge_input(raw)
            if norm.parent_relay_id == norm.child_relay_id:
                raise ValueError(f"禁止自环边：{norm.parent_relay_id}")
            if norm.parent_relay_id not in relays_map or norm.child_relay_id not in relays_map:
                raise ValueError(
                    f"边端点不在本事件节点集合内：{norm.parent_relay_id}->{norm.child_relay_id}"
                )
            parent_rec = relays_map[norm.parent_relay_id]
            child_rec = relays_map[norm.child_relay_id]
            if norm.link_basis == "explicit_parent_id" and child_rec.parent_relay_id != norm.parent_relay_id:
                raise ValueError(
                    f"边 {norm.parent_relay_id}->{norm.child_relay_id} 不具备显式父指针，不能标为 explicit_parent_id。"
                )
            if norm.link_basis == "same_correlation" and child_rec.correlation_id != parent_rec.correlation_id:
                raise ValueError(
                    f"边 {norm.parent_relay_id}->{norm.child_relay_id} 不属同一 correlation_id，不能标为 same_correlation。"
                )
            key = (norm.parent_relay_id, norm.child_relay_id)
            if key in proposed_seen:
                prev = proposed_seen[key]
                if (
                    prev.edge_type,
                    prev.link_basis,
                    prev.evidence_note_id,
                    prev.reason,
                ) != (
                    norm.edge_type,
                    norm.link_basis,
                    norm.evidence_note_id,
                    norm.reason,
                ):
                    raise ValueError(
                        f"存在冲突的重复边声明：{norm.parent_relay_id}->{norm.child_relay_id}"
                        f"（{prev.edge_type} 与 {norm.edge_type}）。"
                    )
                continue
            proposed_seen[key] = norm
            if key in edge_map:
                exist = edge_map[key][0]
                if (
                    norm.edge_type != exist.edge_type
                    or norm.evidence_note_id != exist.evidence_note_id
                    or (norm.reason and norm.reason != exist.reason)
                ):
                    raise ValueError(
                        f"新增边声明与已有边冲突：{norm.parent_relay_id}->{norm.child_relay_id}"
                        f"（已有 {exist.edge_type}，新增 {norm.edge_type}）。"
                    )
                continue
            edge_map[key] = (norm, False)

    # 第一层确定性硬贴 1：explicit_parent_id
    for rid in all_node_ids:
        child = relays_map[rid]
        pid = child.parent_relay_id
        if not pid or pid not in relays_map:
            continue
        if pid == rid:
            raise ValueError(f"禁止自环边：{rid}")
        parent = relays_map[pid]
        is_rev = _is_reverse_reply(parent, child)
        auto_type: EventEdgeType = "reply_back" if is_rev else "continue"
        key = (pid, rid)
        existing_entry = edge_map.get(key)
        if existing_entry is None:
            edge_map[key] = (
                EventEdgeInput(
                    parent_relay_id=pid,
                    child_relay_id=rid,
                    edge_type=auto_type,
                    link_basis="explicit_parent_id",
                    evidence_note_id=None,
                    reason="",
                ),
                False,
            )
        elif not existing_entry[1]:
            cur_edge = existing_entry[0]
            if cur_edge.edge_type == "indirect_handoff":
                continue
            if cur_edge.edge_type == "continue":
                edge_map[key] = (
                    EventEdgeInput(
                        parent_relay_id=cur_edge.parent_relay_id,
                        child_relay_id=cur_edge.child_relay_id,
                        edge_type=auto_type,
                        link_basis="explicit_parent_id",
                        evidence_note_id=cur_edge.evidence_note_id,
                        reason=cur_edge.reason,
                    ),
                    False,
                )
            elif cur_edge.edge_type == "branch":
                if is_rev:
                    raise ValueError(
                        f"硬链精确反向回传 {pid}->{rid} 必须记为 reply_back，不能标为 branch。"
                    )
                edge_map[key] = (
                    EventEdgeInput(
                        parent_relay_id=cur_edge.parent_relay_id,
                        child_relay_id=cur_edge.child_relay_id,
                        edge_type="branch",
                        link_basis="explicit_parent_id",
                        evidence_note_id=cur_edge.evidence_note_id,
                        reason=cur_edge.reason,
                    ),
                    False,
                )
            else:
                # reply_back / merge_join 绝不自动降级为 continue，交由门禁 4 严格拦截非法方向或单父合流。
                edge_map[key] = (
                    EventEdgeInput(
                        parent_relay_id=cur_edge.parent_relay_id,
                        child_relay_id=cur_edge.child_relay_id,
                        edge_type=cur_edge.edge_type,
                        link_basis="explicit_parent_id",
                        evidence_note_id=cur_edge.evidence_note_id,
                        reason=cur_edge.reason,
                    ),
                    False,
                )

    def _incoming_counts() -> dict[str, int]:
        counts = {rid: 0 for rid in all_node_ids}
        for _p, c in edge_map:
            counts[c] = counts.get(c, 0) + 1
        return counts

    # 第一层确定性硬贴 2：same_correlation（仅为仍无入边的节点补挂）
    in_counts = _incoming_counts()
    for rid in all_node_ids:
        if rid in existing_nodes or in_counts[rid] > 0:
            continue
        child = relays_map[rid]
        c_key = (child.created_at, child.relay_id)
        candidates = [
            relays_map[cand_id]
            for cand_id in all_node_ids
            if cand_id != rid
            and relays_map[cand_id].correlation_id == child.correlation_id
            and relays_map[cand_id].created_at <= child.created_at
            and (relays_map[cand_id].created_at, cand_id) < c_key
            and _is_employee_connected(relays_map[cand_id], child)
        ]
        if not candidates:
            continue
        candidates.sort(
            key=lambda p: (
                1 if p.to_employee_id == child.from_employee_id else 0,
                p.created_at,
                p.relay_id,
            ),
            reverse=True,
        )
        parent = candidates[0]
        auto_type = "reply_back" if _is_reverse_reply(parent, child) else "continue"
        edge_map[(parent.relay_id, rid)] = (
            EventEdgeInput(
                parent_relay_id=parent.relay_id,
                child_relay_id=rid,
                edge_type=auto_type,
                link_basis="same_correlation",
                evidence_note_id=None,
                reason="",
            ),
            False,
        )
        in_counts[rid] += 1

    # 向后兼容合成边：仅在 allow_legacy_backfill=True 时为仍无入边的新增节点补挂兼容前驱。
    if allow_legacy_backfill:
        in_counts = _incoming_counts()
        for rid in all_node_ids:
            if rid in existing_nodes or in_counts[rid] > 0:
                continue
            child = relays_map[rid]
            c_key = (child.created_at, child.relay_id)
            candidates = [
                relays_map[cand_id]
                for cand_id in all_node_ids
                if cand_id != rid
                and relays_map[cand_id].created_at <= child.created_at
                and (relays_map[cand_id].created_at, cand_id) < c_key
                and _is_employee_connected(relays_map[cand_id], child)
            ]
            if not candidates:
                continue
            candidates.sort(
                key=lambda p: (
                    1 if p.to_employee_id == child.from_employee_id else 0,
                    p.created_at,
                    p.relay_id,
                ),
                reverse=True,
            )
            parent = candidates[0]
            auto_type = "reply_back" if _is_reverse_reply(parent, child) else "continue"
            edge_map[(parent.relay_id, rid)] = (
                EventEdgeInput(
                    parent_relay_id=parent.relay_id,
                    child_relay_id=rid,
                    edge_type=auto_type,
                    link_basis="legacy_backfill",
                    evidence_note_id=None,
                    reason="",
                ),
                False,
            )
            in_counts[rid] += 1

    final_edges = [entry[0] for entry in edge_map.values()]
    parents_of: dict[str, list[str]] = {rid: [] for rid in all_node_ids}
    children_of: dict[str, list[str]] = {rid: [] for rid in all_node_ids}

    leak_notes_pool: list[WorkNoteRecord] = list(notes_map.values())
    if peeked_notes:
        seen_nids = {n.note_id for n in leak_notes_pool}
        for n in peeked_notes.values():
            if n.note_id not in seen_nids:
                seen_nids.add(n.note_id)
                leak_notes_pool.append(n)

    # 门禁 2/3/4/6：端点合法、时间因果单调、人物衔接与口头转交凭据、理由脱敏
    for edge in final_edges:
        if edge.parent_relay_id == edge.child_relay_id:
            raise ValueError(f"禁止自环边：{edge.parent_relay_id}")
        parent = relays_map.get(edge.parent_relay_id)
        child = relays_map.get(edge.child_relay_id)
        if parent is None or child is None:
            raise ValueError(f"边端点不在事件节点集合内：{edge.parent_relay_id}->{edge.child_relay_id}")
        if parent.created_at > child.created_at:
            raise ValueError(
                f"时间因果倒挂：父交互 {parent.relay_id} 晚于子交互 {child.relay_id}。"
            )

        if edge.edge_type in {"continue", "branch"}:
            if edge.evidence_note_id is not None:
                raise ValueError(f"{edge.edge_type} 边不允许携带 evidence_note_id，仅 indirect_handoff 允许。")
            if not _is_employee_connected(parent, child):
                raise ValueError(
                    f"人物不衔接：{parent.from_employee_id}→{parent.to_employee_id} 无法无凭据直接连向 "
                    f"{child.from_employee_id}→{child.to_employee_id}；若为口头转交请标 indirect_handoff 并附真实 evidence_note_id。"
                )
        elif edge.edge_type == "reply_back":
            if edge.evidence_note_id is not None:
                raise ValueError("reply_back 边不允许携带 evidence_note_id。")
            if not _is_reverse_reply(parent, child):
                raise ValueError(
                    f"reply_back 方向不匹配：{child.from_employee_id}→{child.to_employee_id} 并非 "
                    f"{parent.from_employee_id}→{parent.to_employee_id} 的精确反向回传。"
                )
        elif edge.edge_type == "merge_join":
            if edge.evidence_note_id is not None:
                raise ValueError("merge_join 边不允许携带 evidence_note_id。")
            if not _is_employee_connected(parent, child):
                raise ValueError(
                    f"merge_join 人物不衔接：{parent.from_employee_id}→{parent.to_employee_id} "
                    f"无法汇合至 {child.from_employee_id}→{child.to_employee_id}。"
                )
        elif edge.edge_type == "indirect_handoff":
            if not edge.evidence_note_id:
                raise ValueError("indirect_handoff 边必须携带真实的 evidence_note_id 工作笔记凭据。")
            note = notes_map.get(edge.evidence_note_id)
            if note is None:
                raise ValueError(f"indirect_handoff 凭据笔记不存在：{edge.evidence_note_id}")
            if note.withdrawn_at is not None:
                raise ValueError(f"indirect_handoff 凭据笔记已撤回：{edge.evidence_note_id}")
            note_created = ensure_utc_datetime(note.created_at)
            assert note_created is not None
            if safe_cutoff is not None and note_created > safe_cutoff:
                raise ValueError(f"indirect_handoff 凭据笔记晚于冻结边界 cutoff_at：{edge.evidence_note_id}")
            allowed_owners = {parent.from_employee_id, parent.to_employee_id, child.from_employee_id}
            if note.employee_id not in allowed_owners:
                raise ValueError(
                    f"indirect_handoff 凭据笔记归属无关员工（{note.employee_id}），须属 {sorted(allowed_owners)} 之一。"
                )

        parents_of[edge.child_relay_id].append(edge.parent_relay_id)
        children_of[edge.parent_relay_id].append(edge.child_relay_id)

    # 门禁 6 批量校验（仅针对本轮新增边的非空 reason，确保每个敏感原件文件至多流式扫描一次）
    new_reasons = [edge.reason for edge, is_existing in edge_map.values() if edge.reason and not is_existing]
    if new_reasons:
        if sealed_guard is not None:
            sealed_guard.assert_clean(new_reasons)
        _check_reasons_no_note_leak(new_reasons, leak_notes_pool)

    # merge_join 必须汇聚至少 2 条父边
    merge_children = {e.child_relay_id for e in final_edges if e.edge_type == "merge_join"}
    for child_id in merge_children:
        if len(parents_of[child_id]) < 2:
            raise ValueError(f"merge_join 子节点 {child_id} 至少需要关联 2 条父边，当前仅 {len(parents_of[child_id])} 条。")

    # 门禁 5：Kahn 拓扑排序判环并计算真实拓扑深度
    in_degree = {rid: len(parents_of[rid]) for rid in all_node_ids}
    queue: deque[str] = deque(rid for rid in all_node_ids if in_degree[rid] == 0)
    topo_order: list[str] = []
    node_depths: dict[str, int] = {}
    while queue:
        u = queue.popleft()
        topo_order.append(u)
        node_depths[u] = 0 if not parents_of[u] else max(node_depths[p] + 1 for p in parents_of[u])
        for v in children_of[u]:
            in_degree[v] -= 1
            if in_degree[v] == 0:
                queue.append(v)

    if len(topo_order) != len(all_node_ids):
        raise ValueError("检测到因果环路，事件边集必须为有向无环图（DAG）。")

    root_relay_ids = tuple(rid for rid in all_node_ids if not parents_of[rid])

    # 门禁 1：唯一初始根、全图有向连通与禁止向旧事件倾倒断链子链
    if len(all_node_ids) > 1 and require_connected:
        if len(root_relay_ids) != 1:
            raise ValueError(
                f"多节点事件必须存在唯一初始根节点且全图有向连通，当前检测到 {len(root_relay_ids)} 个无父节点：{', '.join(root_relay_ids[:3])}。"
            )
        root_id = root_relay_ids[0]
        visited = {root_id}
        bfs = deque([root_id])
        while bfs:
            cur = bfs.popleft()
            for nxt in children_of[cur]:
                if nxt not in visited:
                    visited.add(nxt)
                    bfs.append(nxt)
        if len(visited) != len(all_node_ids):
            missing = [rid for rid in all_node_ids if rid not in visited]
            raise ValueError(f"事件链存在从根节点有向不可达的孤立节点：{missing[0]}。")

        if existing_nodes:
            reached = set(existing_nodes)
            bfs = deque(existing_nodes)
            while bfs:
                cur = bfs.popleft()
                for nxt in children_of[cur]:
                    if nxt not in reached:
                        reached.add(nxt)
                        bfs.append(nxt)
            unattached = [rid for rid in all_node_ids if rid not in reached]
            if unattached:
                raise ValueError(
                    f"禁止向已有事件倾倒孤立节点或断链子链，以下节点未从已有事件连通：{unattached[0]}。"
                )

    open_tip_relay_ids = tuple(rid for rid in all_node_ids if not children_of[rid])
    root_employee_ids = _dedupe_ordered([relays_map[rid].from_employee_id for rid in root_relay_ids])
    leaf_employee_ids = _dedupe_ordered([relays_map[rid].to_employee_id for rid in open_tip_relay_ids])

    depth_ordered = sorted(all_node_ids, key=lambda rid: (node_depths[rid], relays_map[rid].created_at, rid))
    participants: list[str] = []
    for rid in depth_ordered:
        r = relays_map[rid]
        participants.append(r.from_employee_id)
        participants.append(r.to_employee_id)

    first_at = min(r.created_at for r in relays_map.values())
    last_at = max(r.created_at for r in relays_map.values())
    final_edges.sort(key=lambda e: (node_depths[e.child_relay_id], e.parent_relay_id, e.child_relay_id))

    return ResolvedEventDAG(
        edges=tuple(final_edges),
        root_relay_ids=root_relay_ids,
        open_tip_relay_ids=open_tip_relay_ids,
        node_depths=node_depths,
        participant_ids=_dedupe_ordered(participants),
        root_employee_ids=root_employee_ids,
        leaf_employee_ids=leaf_employee_ids,
        first_relay_at=first_at,
        last_relay_at=last_at,
    )


def render_event_dag_skeleton(
    items: Sequence[EventItemRecord | EventItemInput],
    relays_map: Mapping[str, RelayRecord],
    edges: Sequence[EventEdgeRecord | EventEdgeInput],
    open_tip_relay_ids: Sequence[str],
    *,
    max_nodes: int = 12,
) -> str:
    """将当前事件分支骨架、根与活跃分支末端紧凑渲染供追溯 Agent 精准贴点。"""
    if not relays_map:
        return ""
    parent_set = {e.parent_relay_id for e in edges}
    child_set = {e.child_relay_id for e in edges}
    depth_map = {it.relay_id: int(it.hop_order) for it in items if it.relay_id in relays_map}
    tip_set = set(open_tip_relay_ids)
    root_ids = [
        rid
        for rid in sorted(relays_map.keys(), key=lambda k: (relays_map[k].created_at, k))
        if rid not in child_set
    ]
    tip_ids = [rid for rid in open_tip_relay_ids if rid in relays_map]

    # 保底保留全部根节点 + 全部活跃分支末端，剩余配额按最近发生时间填充。
    selected_set: set[str] = set()
    selected: list[str] = []
    for rid in [*root_ids, *tip_ids]:
        if rid not in selected_set:
            selected_set.add(rid)
            selected.append(rid)
    remaining = sorted(
        (rid for rid in relays_map if rid not in selected_set),
        key=lambda k: (relays_map[k].created_at, k),
        reverse=True,
    )
    for rid in remaining:
        if len(selected) >= max(len(root_ids) + len(tip_ids), max_nodes):
            break
        selected_set.add(rid)
        selected.append(rid)

    selected.sort(key=lambda k: (depth_map.get(k, 0), relays_map[k].created_at, k))
    lines = ["当前事件分支骨架（新增交互请通过 edge_attachments 精准贴到对应父节点）："]
    lines.append("节点：")
    for rid in selected:
        r = relays_map[rid]
        tags: list[str] = []
        if rid not in child_set:
            tags.append("[根]")
        if rid in tip_set or rid not in parent_set:
            tags.append("[活跃分支末端]")
        tag_str = (" " + " ".join(tags)) if tags else ""
        summary = " ".join(r.summary.replace("\r", " ").replace("\n", " ").split())[:40]
        ts = r.created_at.strftime("%Y-%m-%d %H:%M")
        lines.append(
            f"- {rid} | depth={depth_map.get(rid, 0)} | {r.from_employee_id}→{r.to_employee_id} "
            f"| {r.intent} | {ts}{tag_str} | {summary}"
        )
    shown_edges = [
        e for e in edges if e.parent_relay_id in selected_set and e.child_relay_id in selected_set
    ]
    if shown_edges:
        lines.append("已有边：")
        for e in shown_edges:
            lines.append(f"- {e.parent_relay_id} -> {e.child_relay_id} [{e.edge_type}/{e.link_basis}]")
    if len(relays_map) > len(selected_set):
        lines.append(f"（已省略 {len(relays_map) - len(selected_set)} 个较早中间节点，全部根与活跃末端已完整展示。）")
    return "\n".join(lines)
