"""Entrance 通行证路径解析与零明文 0600 校验辅助。"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from agent_core import load_entrance_pass_file as _load_http_entrance_pass_file
from presence import load_entrance_pass_file as _load_voice_entrance_pass_file
from pydantic import SecretStr


def normalize_optional_path(raw: str | None) -> str:
    """去除首尾空白并对非空路径执行 ~ 展开（避免上游加载器未展开导致打开失败）。"""
    if raw is None:
        return ""
    cleaned = raw.strip()
    if not cleaned:
        return ""
    return str(Path(cleaned).expanduser())


def resolve_module_pass_file(env: Mapping[str, str], *, module_key: str) -> str:
    """按 模块覆盖键 -> 顶层 ENTRANCE_PASS_FILE 优先级解析通行证路径并展开 ~。"""
    module_raw = env.get(module_key)
    if module_raw is not None and module_raw.strip():
        return normalize_optional_path(module_raw)
    return normalize_optional_path(env.get("ENTRANCE_PASS_FILE"))


def validate_and_load_http_entrance_pass(path: str) -> tuple[str, SecretStr]:
    """展开路径并调用 agent-core 通行证加载器（校验普通文件、属主与严格 0600，报错不含原文）。"""
    expanded = normalize_optional_path(path)
    if not expanded:
        raise ValueError("通行证文件路径不能为空。")
    return _load_http_entrance_pass_file(expanded)


def validate_voice_entrance_pass(path: str) -> None:
    """展开路径并调用 presence 通行证加载器校验 0600 权限与格式（不返回明文）。"""
    expanded = normalize_optional_path(path)
    if not expanded:
        raise ValueError("语音通行证文件路径不能为空。")
    _load_voice_entrance_pass_file(expanded)
