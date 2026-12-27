"""仓储层业务异常定义，就近提供脱敏可读错误语义。"""

from __future__ import annotations


class RepositoryError(Exception):
    """仓储层异常基类。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class NotFoundError(RepositoryError):
    """记录不存在或超出当前主人可信访问范围（不泄露他人记录是否存在）。"""


class ConflictError(RepositoryError):
    """唯一约束冲突或乐观锁版本不匹配。"""


class PolicyViolationError(RepositoryError):
    """违背业务状态机、方案 A 引用门禁或条数上限策略。"""
