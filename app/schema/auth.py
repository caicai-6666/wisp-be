"""统一认证与当前员工个人资料接口 DTO。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, StrictBool


class AuthProviderItemResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: str
    display_name: str
    configured: bool
    public_config: dict[str, Any] = Field(default_factory=dict)


class AuthProvidersResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    providers: list[AuthProviderItemResponse]


class AuthLoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: str = Field(min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)


class EmployeeProfileResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    employee_id: str
    display_name: str
    department: str
    title: str
    voice_dnd: bool
    auth_provider: str


class AuthLoginResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    token: str
    expires_in_seconds: int
    provider: str
    employee: EmployeeProfileResponse


class AuthLogoutResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    logged_out: bool


class UpdateVoiceDndRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    voice_dnd: StrictBool
