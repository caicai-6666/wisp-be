"""可复用员工检索子 Agent 统一导出（双层候选集收窄 + 单例 CachePool）。"""

from .models import (
    EmployeeCandidateItem,
    EmployeeFinderSubmission,
    EmployeeSearchBackend,
    EmployeeSearchResultSet,
    EmployeeSearchSettings,
    EmployeeSearchViewMode,
    MySQLEmployeeSearchBackend,
)
from .outer_tools import (
    FindColleagueWispArguments,
    SearchEmployeesArguments,
    ViewColleagueCandidatesArguments,
    ViewEmployeeCandidatesArguments,
    build_backstage_employee_search_tools,
    build_foreground_colleague_search_tools,
)
from .pool import (
    BACKSTAGE_EMPLOYEE_CACHE_POOL,
    EmployeeCandidatePool,
    FOREGROUND_EMPLOYEE_CACHE_POOL,
)
from .prompts import EMPLOYEE_FINDER_ROLE_PROMPT
from .runner import EmployeeFinderOutcome, EmployeeFinderRunner
from .sub_tools import build_employee_finder_sub_tools

__all__ = [
    "BACKSTAGE_EMPLOYEE_CACHE_POOL",
    "EMPLOYEE_FINDER_ROLE_PROMPT",
    "EmployeeCandidateItem",
    "EmployeeCandidatePool",
    "EmployeeFinderOutcome",
    "EmployeeFinderRunner",
    "EmployeeFinderSubmission",
    "EmployeeSearchBackend",
    "EmployeeSearchResultSet",
    "EmployeeSearchSettings",
    "EmployeeSearchViewMode",
    "FOREGROUND_EMPLOYEE_CACHE_POOL",
    "FindColleagueWispArguments",
    "MySQLEmployeeSearchBackend",
    "SearchEmployeesArguments",
    "ViewColleagueCandidatesArguments",
    "ViewEmployeeCandidatesArguments",
    "build_backstage_employee_search_tools",
    "build_employee_finder_sub_tools",
    "build_foreground_colleague_search_tools",
]
