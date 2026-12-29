"""API 路由统一导出。"""

from .artifacts import router as artifacts_router
from .auth import router as auth_router
from .chat import router as chat_router
from .events import router as events_router
from .health import router as health_router
from .me import router as me_router
from .references import router as references_router
from .relays import router as relays_router
from .voice import router as voice_router
from .work_notes import router as work_notes_router

__all__ = [
    "artifacts_router",
    "auth_router",
    "chat_router",
    "events_router",
    "health_router",
    "me_router",
    "references_router",
    "relays_router",
    "voice_router",
    "work_notes_router",
]
