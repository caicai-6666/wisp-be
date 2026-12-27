"""5 张 wisp_* 业务表异步仓储统一导出。"""

from .artifact import ArtifactRepository
from .employee import EmployeeRepository
from .guidance_note import GuidanceNoteRepository
from .relay import RelayRepository
from .work_note import WorkNoteRepository

__all__ = [
    "ArtifactRepository",
    "EmployeeRepository",
    "GuidanceNoteRepository",
    "RelayRepository",
    "WorkNoteRepository",
]
