"""轻量健康检查路由（不依赖外部模型或慢查询）。"""

from __future__ import annotations

from fastapi import APIRouter

router = APIRouter(tags=["health"])


@router.get("/health")
async def health_check() -> dict[str, str]:
    """返回服务存活状态，供容器探针与前端/网关探活。"""
    return {"status": "ok", "service": "wisp-be"}
