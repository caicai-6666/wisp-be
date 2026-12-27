"""API 路由统一导出。"""

from .artifacts import router as artifacts_router
from .chat import router as chat_router
from .guidance_notes import router as guidance_notes_router
from .health import router as health_router
from .relays import router as relays_router
from .voice import router as voice_router
from .work_notes import router as work_notes_router

__all__ = [
    "artifacts_router",
    "chat_router",
    "guidance_notes_router",
    "health_router",
    "relays_router",
    "voice_router",
    "work_notes_router",
]
