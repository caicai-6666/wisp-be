"""当前登录员工信息与语音免打扰偏好路由。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from app.repository.employee import EmployeeRepository
from app.schema import EmployeeProfileResponse, UpdateVoiceDndRequest
from app.service.auth import AuthService, AuthenticatedEmployee, get_current_employee
from app.service.errors import map_repository_error

from .auth import to_employee_profile

router = APIRouter(prefix="/me", tags=["me"])


@router.get("", response_model=EmployeeProfileResponse)
async def get_me(
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> EmployeeProfileResponse:
    """返回当前登录在职员工名片并自动触发 7 天会话滑动续期。"""
    return to_employee_profile(current)


@router.patch("/voice-dnd", response_model=EmployeeProfileResponse)
async def update_voice_dnd(
    request: Request,
    body: UpdateVoiceDndRequest,
    current: AuthenticatedEmployee = Depends(get_current_employee),
) -> EmployeeProfileResponse:
    """持久化更新当前员工的语音主动提醒免打扰偏好并返回最新名片。"""
    employee_repo: EmployeeRepository = request.app.state.employee_repo
    auth_service: AuthService = request.app.state.auth_service
    try:
        updated = await employee_repo.set_voice_dnd(
            owner_employee_id=current.employee_id,
            voice_dnd=body.voice_dnd,
        )
    except Exception as exc:
        raise map_repository_error(exc) from exc
    return to_employee_profile(
        auth_service.to_authenticated(updated, provider=current.auth_provider),
    )
