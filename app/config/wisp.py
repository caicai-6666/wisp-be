"""Wisp 协同策略与 hy-memory 长期记忆配置。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from .env import PROJECT_ROOT, load_raw_env


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or not raw.strip():
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"非法布尔配置值：{raw}")


def _parse_optional_int(raw: str | None) -> int | None:
    if raw is None or not raw.strip():
        return None
    return int(raw.strip())


def _parse_csv_tuple(raw: str | None) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return ()
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def _resolve_storage_dir(raw_path: str | None) -> Path:
    value = (raw_path or "./data/hy_memory").strip()
    path = Path(value)
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


class WispPolicySettings(BaseModel):
    """单公司 Wisp 协同与交互策略配置。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_hops: int = Field(default=3, ge=1, le=20)
    voice_proactive_enabled: bool = Field(default=True)
    voice_cooldown_seconds: int = Field(default=5, ge=0, le=300)
    default_artifact_sensitivity: str = Field(default="unclassified", min_length=1)
    guidance_max_active: int = Field(default=5, ge=1, le=50)
    approver_auth_subjects: tuple[str, ...] = Field(default=())
    artifact_max_upload_bytes: int = Field(default=20 * 1024 * 1024, ge=1024)
    artifact_inspect_max_chars: int = Field(default=4000, ge=256, le=32000)


class HyMemorySettings(BaseModel):
    """hy-memory 长期记忆配置（密钥严格以 SecretStr 保存）。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    storage_dir: Path = Field(default=PROJECT_ROOT / "data" / "hy_memory")
    llm_base_url: str = Field(default="")
    llm_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    llm_model: str = Field(default="")
    embedding_base_url: str = Field(default="")
    embedding_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    embedding_model: str = Field(default="")
    embedding_dims: int | None = Field(default=None, ge=1)


def load_wisp_policy_settings(env_file: str | Path | None = None) -> WispPolicySettings:
    """加载 WISP_* 策略配置。"""
    env = load_raw_env(env_file)
    return WispPolicySettings(
        max_hops=int(env.get("WISP_MAX_HOPS") or 3),
        voice_proactive_enabled=_parse_bool(env.get("WISP_VOICE_PROACTIVE_ENABLED"), True),
        voice_cooldown_seconds=int(env.get("WISP_VOICE_COOLDOWN_SECONDS") or 5),
        default_artifact_sensitivity=env.get("WISP_DEFAULT_ARTIFACT_SENSITIVITY") or "unclassified",
        guidance_max_active=int(env.get("WISP_GUIDANCE_MAX_ACTIVE") or 5),
        approver_auth_subjects=_parse_csv_tuple(env.get("WISP_APPROVER_AUTH_SUBJECTS")),
        artifact_max_upload_bytes=int(env.get("WISP_ARTIFACT_MAX_UPLOAD_BYTES") or (20 * 1024 * 1024)),
        artifact_inspect_max_chars=int(env.get("WISP_ARTIFACT_INSPECT_MAX_CHARS") or 4000),
    )


def load_hy_memory_settings(env_file: str | Path | None = None) -> HyMemorySettings:
    """加载 HY_MEMORY_* 配置。"""
    env = load_raw_env(env_file)
    return HyMemorySettings(
        storage_dir=_resolve_storage_dir(env.get("HY_MEMORY_STORAGE_DIR")),
        llm_base_url=(env.get("HY_MEMORY_LLM_BASE_URL") or "").strip(),
        llm_api_key=SecretStr(env.get("HY_MEMORY_LLM_API_KEY") or ""),
        llm_model=(env.get("HY_MEMORY_LLM_MODEL") or "").strip(),
        embedding_base_url=(env.get("HY_MEMORY_EMBEDDING_BASE_URL") or "").strip(),
        embedding_api_key=SecretStr(env.get("HY_MEMORY_EMBEDDING_API_KEY") or ""),
        embedding_model=(env.get("HY_MEMORY_EMBEDDING_MODEL") or "").strip(),
        embedding_dims=_parse_optional_int(env.get("HY_MEMORY_EMBEDDING_DIMS")),
    )
