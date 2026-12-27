"""环境变量加载基准：统一以仓库根目录定位 .env，进程环境变量优先。"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_FILE = PROJECT_ROOT / ".env"


def load_raw_env(env_file: str | Path | None = None) -> dict[str, str]:
    """读取指定或默认 .env（不展开 ${...}），并允许进程环境变量覆盖。"""
    target = Path(env_file) if env_file is not None else DEFAULT_ENV_FILE
    file_values = (
        {
            key: value
            for key, value in dotenv_values(target, interpolate=False).items()
            if value is not None
        }
        if target.is_file()
        else {}
    )
    return {**file_values, **os.environ}
