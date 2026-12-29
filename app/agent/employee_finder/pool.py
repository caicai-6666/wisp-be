"""双层候选集存储：内层单调工作集与外层模块级不可变单例 CachePool。"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping, Sequence
from typing import Literal

from agent_core.core.tool.cache import CachePool

from .models import EmployeeSearchResultSet


def _mark_result_closed(_key: str, entry: EmployeeSearchResultSet) -> None:
    """被 LRU 驱逐或会话释放时显式置位 closed，阻止旧 result_id 继续复用。"""
    entry.closed = True


# CacheScope.store_for 对同名 CachePool 执行 `existing is pool` 对象身份校验，必须保持模块级不可变单例。
FOREGROUND_EMPLOYEE_CACHE_POOL: CachePool[EmployeeSearchResultSet] = CachePool(
    name="wisp_foreground_employee_results",
    capacity=16,
    scope="session",
    on_evict=_mark_result_closed,
)
BACKSTAGE_EMPLOYEE_CACHE_POOL: CachePool[EmployeeSearchResultSet] = CachePool(
    name="wisp_backstage_employee_results",
    capacity=16,
    scope="session",
    on_evict=_mark_result_closed,
)


def _merge_reason(old: str | None, new: str | None) -> str:
    parts: list[str] = []
    for raw in (old, new):
        if not raw:
            continue
        for seg in raw.split("；"):
            cleaned = seg.strip()
            if cleaned and cleaned not in parts:
                parts.append(cleaned)
    return "；".join(parts)[:200]


class EmployeeCandidatePool:
    """单次子 Agent 检索期内的有界单调候选工作集（严守所有产出 ⊆ initial_allowed_ids）。"""

    def __init__(
        self,
        initial_allowed_ids: Sequence[str] | set[str] | frozenset[str],
        *,
        capacity: int = 32,
    ) -> None:
        if type(capacity) is not int or capacity < 1:
            raise ValueError("候选工作集容量必须为正整数")
        seen: set[str] = set()
        ordered: list[str] = []
        for raw in initial_allowed_ids:
            cleaned = str(raw).strip()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                ordered.append(cleaned)
        self._initial_ordered: tuple[str, ...] = tuple(ordered)
        self._initial_set: frozenset[str] = frozenset(ordered)
        self._capacity = capacity
        self._scopes: OrderedDict[str, tuple[str, ...]] = OrderedDict()
        self._reasons: dict[str, dict[str, str]] = {}
        self._seq = 0
        self.closed = False

    @property
    def initial_allowed_ids(self) -> tuple[str, ...]:
        return self._initial_ordered

    @property
    def initial_allowed_set(self) -> frozenset[str]:
        return self._initial_set

    def _ensure_open(self) -> None:
        if self.closed:
            raise ValueError("候选工作集已关闭。")

    def resolve_scope(self, scope_id: str | None) -> tuple[str, ...]:
        """解析 scope_id 对应的允许员工 ID 序列；省略时返回初始上界。"""
        self._ensure_open()
        if scope_id is None:
            return self._initial_ordered
        cleaned = scope_id.strip()
        if cleaned not in self._scopes:
            raise ValueError(f"scope_id 无效或已淘汰（{cleaned}），请重新检索或省略 scope_id 从初始范围开始。")
        self._scopes.move_to_end(cleaned)
        return self._scopes[cleaned]

    def _reason_map(self, scope_id: str | None) -> dict[str, str]:
        if scope_id is None:
            return {}
        return dict(self._reasons.get(scope_id.strip(), {}))

    def _allocate_scope(self, employee_ids: tuple[str, ...], reasons: dict[str, str]) -> str:
        self._seq += 1
        sid = f"scope-{self._seq}"
        self._scopes[sid] = employee_ids
        self._reasons[sid] = reasons
        self._scopes.move_to_end(sid)
        while len(self._scopes) > self._capacity:
            evicted_key, _ = self._scopes.popitem(last=False)
            self._reasons.pop(evicted_key, None)
        return sid

    def narrow(
        self,
        employee_ids: Sequence[str],
        *,
        reasons: Mapping[str, str] | None = None,
        parent_scope_id: str | None = None,
    ) -> tuple[str, tuple[str, ...]]:
        """在 parent_scope_id（省略则为初始上界）内单调写入新候选工作集并返回新 scope_id。"""
        upper_tuple = self.resolve_scope(parent_scope_id)
        upper_set = set(upper_tuple)
        parent_reasons = self._reason_map(parent_scope_id)
        seen: set[str] = set()
        kept: list[str] = []
        merged_reasons: dict[str, str] = {}
        extra_reasons = reasons or {}
        for raw in employee_ids:
            eid = str(raw).strip()
            if eid and eid in upper_set and eid in self._initial_set and eid not in seen:
                seen.add(eid)
                kept.append(eid)
                reason = _merge_reason(parent_reasons.get(eid), extra_reasons.get(eid))
                if reason:
                    merged_reasons[eid] = reason
        result = tuple(kept)
        assert set(result) <= self._initial_set
        sid = self._allocate_scope(result, merged_reasons)
        return sid, result

    def combine(
        self,
        scope_ids: Sequence[str],
        *,
        mode: Literal["intersect", "union"],
    ) -> tuple[str, tuple[str, ...]]:
        """对多个已有 scope_id 求交集或并集，严格受限于 initial_allowed_ids。"""
        self._ensure_open()
        if len(scope_ids) < 2:
            raise ValueError("combine_candidate_scopes 至少需要 2 个 scope_id。")
        resolved = [self.resolve_scope(sid) for sid in scope_ids]
        reason_maps = [self._reason_map(sid) for sid in scope_ids]

        if mode == "intersect":
            common = set(resolved[0])
            for group in resolved[1:]:
                common &= set(group)
            common &= self._initial_set
            ordered = tuple(eid for eid in resolved[0] if eid in common)
        elif mode == "union":
            seen: set[str] = set()
            items: list[str] = []
            for group in resolved:
                for eid in group:
                    if eid in self._initial_set and eid not in seen:
                        seen.add(eid)
                        items.append(eid)
            ordered = tuple(items)
        else:
            raise ValueError(f"不支持的集合合并模式：{mode}")

        merged_reasons: dict[str, str] = {}
        for eid in ordered:
            acc = ""
            for rmap in reason_maps:
                acc = _merge_reason(acc, rmap.get(eid))
            if acc:
                merged_reasons[eid] = acc
        assert set(ordered) <= self._initial_set
        sid = self._allocate_scope(ordered, merged_reasons)
        return sid, ordered

    def validate_final_submission(
        self,
        *,
        scope_id: str | None,
        ordered_employee_ids: Sequence[str],
        match_reasons: Mapping[str, str] | None = None,
    ) -> tuple[tuple[str, ...], dict[str, str]]:
        """校验最终提交候选集严格落在 scope_id 与 initial_allowed_ids 之内并合并命中原因。"""
        upper_tuple = self.resolve_scope(scope_id)
        upper_set = set(upper_tuple)
        base_reasons = self._reason_map(scope_id)

        if ordered_employee_ids:
            seen: set[str] = set()
            chosen: list[str] = []
            for raw in ordered_employee_ids:
                eid = str(raw).strip()
                if not eid or eid not in upper_set or eid not in self._initial_set:
                    raise ValueError(f"候选结果包含超出当前范围或不存在的员工 ID：{eid}")
                if eid not in seen:
                    seen.add(eid)
                    chosen.append(eid)
            final_ids = tuple(chosen)
        elif scope_id is not None:
            final_ids = tuple(eid for eid in upper_tuple if eid in self._initial_set)
        else:
            final_ids = ()

        final_set = set(final_ids)
        extra = match_reasons or {}
        for raw_key in extra:
            key = str(raw_key).strip()
            if key not in final_set:
                raise ValueError(f"match_reasons 包含不在最终候选集中的员工 ID：{key}")

        merged_reasons: dict[str, str] = {}
        for eid in final_ids:
            merged = _merge_reason(base_reasons.get(eid), extra.get(eid))
            if merged:
                merged_reasons[eid] = merged
        assert set(final_ids) <= self._initial_set
        return final_ids, merged_reasons

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self._scopes.clear()
        self._reasons.clear()
