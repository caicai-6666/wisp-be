"""员工检索子 Agent 领域模型、配置与可扩展存储后端协议（预留 Stage 3 Neo4j 图谱扩展）。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, Protocol

from app.model import EmployeeRecord
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository

EmployeeSearchViewMode = Literal["foreground_colleague", "backstage_company"]


@dataclass(frozen=True)
class EmployeeCandidateItem:
    """单条经过权威回读后的脱敏员工候选摘要。"""

    employee_id: str
    display_name: str
    department: str
    title: str
    status: str
    match_reason: str = ""
    aliases: tuple[str, ...] = ()


@dataclass
class EmployeeSearchResultSet:
    """存入外层 session 级 CachePool 的有界候选结果句柄（仅保存 ID 与说明，翻页时实时回读权威库）。"""

    result_id: str
    employee_ids: tuple[str, ...]
    match_reasons: dict[str, str]
    explanation: str
    include_inactive: bool
    view_mode: EmployeeSearchViewMode
    closed: bool = False


@dataclass(frozen=True)
class EmployeeSearchSettings:
    """双层候选集收窄参数。"""

    inner_pool_capacity: int = 32
    outer_cache_capacity: int = 16
    inline_preview_threshold: int = 5
    default_page_size: int = 10
    max_page_size: int = 20
    heartbeat_interval_seconds: float = 15.0


@dataclass
class EmployeeFinderSubmission:
    """内层子 Agent 暂存的检索收口结果（二次非法提交会先清空此态）。"""

    employee_ids: tuple[str, ...] = ()
    match_reasons: dict[str, str] = field(default_factory=dict)
    explanation: str = ""
    submitted: bool = False


class EmployeeSearchBackend(Protocol):
    """员工检索只读后端协议；未来 Stage 3 可在此协议之外叠加图谱作用域工具。"""

    async def list_by_ids(
        self,
        employee_ids: Sequence[str] | set[str] | frozenset[str],
        *,
        include_inactive: bool = True,
        exclude_employee_id: str | None = None,
    ) -> list[EmployeeRecord]: ...

    async def list_employees(
        self,
        *,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]: ...

    async def list_departments(
        self,
        *,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
    ) -> list[tuple[str, int]]: ...

    async def search_by_department(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]: ...

    async def search_by_name(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]: ...

    async def search_by_alias(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]: ...

    async def search_by_title(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]: ...

    async def list_recent_collaborator_ids(
        self,
        employee_id: str,
        *,
        cutoff_at: datetime | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int = 20,
    ) -> list[tuple[str, int, datetime]]: ...


class MySQLEmployeeSearchBackend:
    """基于 wisp_employees 与 wisp_relays 权威仓储的默认只读检索后端。"""

    def __init__(self, employee_repo: EmployeeRepository, relay_repo: RelayRepository) -> None:
        self._employee_repo = employee_repo
        self._relay_repo = relay_repo

    async def list_by_ids(
        self,
        employee_ids: Sequence[str] | set[str] | frozenset[str],
        *,
        include_inactive: bool = True,
        exclude_employee_id: str | None = None,
    ) -> list[EmployeeRecord]:
        return await self._employee_repo.list_by_ids(
            employee_ids,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
        )

    async def list_employees(
        self,
        *,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        return await self._employee_repo.list_employees(
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def list_departments(
        self,
        *,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
    ) -> list[tuple[str, int]]:
        return await self._employee_repo.list_departments(
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
        )

    async def search_by_department(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        return await self._employee_repo.search_by_department(
            keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def search_by_name(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        return await self._employee_repo.search_by_name(
            keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def search_by_alias(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        return await self._employee_repo.search_by_alias(
            keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def search_by_title(
        self,
        keyword: str,
        *,
        exact: bool = False,
        include_inactive: bool = False,
        exclude_employee_id: str | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int | None = None,
    ) -> list[EmployeeRecord]:
        return await self._employee_repo.search_by_title(
            keyword,
            exact=exact,
            include_inactive=include_inactive,
            exclude_employee_id=exclude_employee_id,
            allowed_ids=allowed_ids,
            limit=limit,
        )

    async def list_recent_collaborator_ids(
        self,
        employee_id: str,
        *,
        cutoff_at: datetime | None = None,
        allowed_ids: Sequence[str] | set[str] | frozenset[str] | None = None,
        limit: int = 20,
    ) -> list[tuple[str, int, datetime]]:
        return await self._relay_repo.list_recent_collaborator_ids(
            employee_id,
            cutoff_at=cutoff_at,
            allowed_ids=allowed_ids,
            limit=limit,
        )
