"""服务层脱敏业务异常与仓储/数据库异常映射。"""

from __future__ import annotations

from asyncmy.errors import IntegrityError

from app.model import ConflictError, NotFoundError, PolicyViolationError


class ServiceError(Exception):
    """对外可安全返回的脱敏业务异常基类。"""

    default_status_code = 400
    default_code = "service_error"

    def __init__(
        self,
        code: str | None = None,
        message: str = "请求处理失败。",
        *,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code or self.default_code
        self.message = message
        self.status_code = status_code if status_code is not None else self.default_status_code


class AuthenticationError(ServiceError):
    default_status_code = 401
    default_code = "unauthorized"


class AuthorizationError(ServiceError):
    default_status_code = 403
    default_code = "forbidden"


class ResourceNotFoundError(ServiceError):
    default_status_code = 404
    default_code = "not_found"


class BusinessConflictError(ServiceError):
    default_status_code = 409
    default_code = "conflict"


class BusinessPolicyError(ServiceError):
    default_status_code = 400
    default_code = "policy_violation"


class InvalidInputError(ServiceError):
    default_status_code = 422
    default_code = "invalid_request"


class ServiceUnavailableError(ServiceError):
    default_status_code = 503
    default_code = "service_unavailable"


class RateLimitError(ServiceError):
    default_status_code = 429
    default_code = "rate_limited"

    def __init__(
        self,
        code: str | None = None,
        message: str = "请求过于频繁，请稍后再试。",
        *,
        retry_after_seconds: int = 1,
    ) -> None:
        super().__init__(code, message, status_code=429)
        self.retry_after_seconds = max(1, int(retry_after_seconds))


def map_repository_error(exc: Exception) -> ServiceError:
    """将仓储或底层唯一约束异常映射为脱敏业务异常，严禁透出 SQL 或原始堆栈。"""
    if isinstance(exc, ServiceError):
        return exc
    if isinstance(exc, NotFoundError):
        return ResourceNotFoundError(exc.code, exc.message)
    if isinstance(exc, ConflictError):
        return BusinessConflictError(exc.code, exc.message)
    if isinstance(exc, PolicyViolationError):
        return BusinessPolicyError(exc.code, exc.message)
    if isinstance(exc, ValueError):
        return InvalidInputError("invalid_request", str(exc))
    if isinstance(exc, IntegrityError):
        errno = exc.args[0] if exc.args else None
        if errno == 1062:
            return BusinessConflictError(
                "idempotency_key_conflict",
                "幂等键或唯一约束冲突，请核对现有记录或更换幂等键后重试。",
            )
        return BusinessConflictError("data_constraint_conflict", "数据约束冲突，请核对后重试。")
    return ServiceError("internal_error", "服务处理异常，请稍后重试。", status_code=500)
