"""Wisp 协同策略与 hy-memory 长期记忆配置。"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator

from .entrance import (
    normalize_optional_path,
    resolve_module_pass_file,
    validate_and_load_http_entrance_pass,
)
from .env import PROJECT_ROOT, load_raw_env

HyMemoryLLMProtocol = Literal["vllm", "entrance", "openai_compatible"]
_VALID_HY_MEMORY_PROTOCOLS = frozenset({"vllm", "entrance", "openai_compatible"})
_ENTRANCE_ALLOWED_LLM_MODEL = "deepseek-flash"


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


def _parse_int_or_default(raw: str | None, default: int) -> int:
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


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
    guidance_inject_max_per_turn: int = Field(default=2, ge=1, le=5)
    guidance_default_remind_interval_hours: int = Field(default=12, ge=1, le=720)
    guidance_default_max_reminders: int = Field(default=3, ge=1, le=20)
    guidance_patrol_enabled: bool = Field(default=False)
    guidance_patrol_interval_seconds: int = Field(default=300, ge=10, le=86400)
    artifact_max_upload_bytes: int = Field(default=20 * 1024 * 1024, ge=1024)
    artifact_inspect_max_chars: int = Field(default=4000, ge=256, le=32000)
    work_note_max_bytes: int = Field(default=524288, ge=1024, le=10 * 1024 * 1024)
    work_note_read_max_lines: int = Field(default=200, ge=20, le=2000)
    work_note_max_files_per_employee: int = Field(default=500, ge=1, le=10000)


class HyMemorySettings(BaseModel):
    """hy-memory 长期记忆配置（密钥严格以 SecretStr 保存，且不缓存通行证解析出的私有地址）。"""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    storage_dir: Path = Field(default=PROJECT_ROOT / "data" / "hy_memory")
    entrance_pass_file: str = Field(default="")
    llm_protocol: HyMemoryLLMProtocol = Field(default="vllm")
    llm_enable_thinking: bool = Field(default=True)
    embedding_send_dimensions: bool = Field(default=False)
    llm_base_url: str = Field(default="")
    llm_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    llm_model: str = Field(default="")
    embedding_base_url: str = Field(default="")
    embedding_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    embedding_model: str = Field(default="")
    embedding_dims: int | None = Field(default=None, ge=1)

    @field_validator("entrance_pass_file", mode="before")
    @classmethod
    def _expand_pass_file(cls, value: object) -> str:
        return normalize_optional_path(value if isinstance(value, str) else None)

    @model_validator(mode="after")
    def _validate_hy_memory_settings(self) -> "HyMemorySettings":
        if self.entrance_pass_file and (
            self.llm_base_url.strip()
            or self.llm_api_key.get_secret_value().strip()
            or self.embedding_base_url.strip()
            or self.embedding_api_key.get_secret_value().strip()
        ):
            raise ValueError(
                "HY_MEMORY 通行证文件与显式 HY_MEMORY_*_BASE_URL / *_API_KEY 互斥，请仅配置一种凭据源。"
            )
        if self.entrance_pass_file and self.llm_model != "" and self.llm_protocol != "entrance":
            raise ValueError("使用通行证文件配置记忆模型时 HY_MEMORY_LLM_PROTOCOL 必须为 entrance。")
        if (self.llm_protocol == "entrance" or self.entrance_pass_file) and self.llm_model != "":
            if self.llm_model != _ENTRANCE_ALLOWED_LLM_MODEL:
                raise ValueError("Entrance 记忆抽取仅放行单模型 deepseek-flash。")
        return self


def load_wisp_policy_settings(env_file: str | Path | None = None) -> WispPolicySettings:
    """加载 WISP_* 策略配置。"""
    env = load_raw_env(env_file)
    return WispPolicySettings(
        max_hops=_parse_int_or_default(env.get("WISP_MAX_HOPS"), 3),
        voice_proactive_enabled=_parse_bool(env.get("WISP_VOICE_PROACTIVE_ENABLED"), True),
        voice_cooldown_seconds=_parse_int_or_default(env.get("WISP_VOICE_COOLDOWN_SECONDS"), 5),
        default_artifact_sensitivity=env.get("WISP_DEFAULT_ARTIFACT_SENSITIVITY") or "unclassified",
        guidance_max_active=_parse_int_or_default(env.get("WISP_GUIDANCE_MAX_ACTIVE"), 5),
        guidance_inject_max_per_turn=_parse_int_or_default(env.get("WISP_GUIDANCE_INJECT_MAX_PER_TURN"), 2),
        guidance_default_remind_interval_hours=_parse_int_or_default(
            env.get("WISP_GUIDANCE_DEFAULT_REMIND_INTERVAL_HOURS"), 12
        ),
        guidance_default_max_reminders=_parse_int_or_default(env.get("WISP_GUIDANCE_DEFAULT_MAX_REMINDERS"), 3),
        guidance_patrol_enabled=_parse_bool(env.get("WISP_GUIDANCE_PATROL_ENABLED"), False),
        guidance_patrol_interval_seconds=_parse_int_or_default(
            env.get("WISP_GUIDANCE_PATROL_INTERVAL_SECONDS"), 300
        ),
        artifact_max_upload_bytes=_parse_int_or_default(
            env.get("WISP_ARTIFACT_MAX_UPLOAD_BYTES"), 20 * 1024 * 1024
        ),
        artifact_inspect_max_chars=_parse_int_or_default(env.get("WISP_ARTIFACT_INSPECT_MAX_CHARS"), 4000),
        work_note_max_bytes=_parse_int_or_default(env.get("WISP_WORK_NOTE_MAX_BYTES"), 524288),
        work_note_read_max_lines=_parse_int_or_default(env.get("WISP_WORK_NOTE_READ_MAX_LINES"), 200),
        work_note_max_files_per_employee=_parse_int_or_default(
            env.get("WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE"), 500
        ),
    )


def load_hy_memory_settings(env_file: str | Path | None = None) -> HyMemorySettings:
    """加载 HY_MEMORY_* 配置。"""
    env = load_raw_env(env_file)
    raw_protocol = (env.get("HY_MEMORY_LLM_PROTOCOL") or "vllm").strip().lower()
    if raw_protocol not in _VALID_HY_MEMORY_PROTOCOLS:
        raise ValueError(f"非法 HY_MEMORY_LLM_PROTOCOL：{raw_protocol}")
    module_pass_raw = env.get("HY_MEMORY_ENTRANCE_PASS_FILE")
    if module_pass_raw is not None and module_pass_raw.strip() and raw_protocol != "entrance":
        raise ValueError("显式配置 HY_MEMORY_ENTRANCE_PASS_FILE 时 HY_MEMORY_LLM_PROTOCOL 必须为 entrance。")
    pass_file = resolve_module_pass_file(env, module_key="HY_MEMORY_ENTRANCE_PASS_FILE")
    settings = HyMemorySettings(
        storage_dir=_resolve_storage_dir(env.get("HY_MEMORY_STORAGE_DIR")),
        entrance_pass_file=pass_file,
        llm_protocol=raw_protocol,  # type: ignore[arg-type]
        llm_enable_thinking=_parse_bool(env.get("HY_MEMORY_LLM_ENABLE_THINKING"), True),
        embedding_send_dimensions=_parse_bool(env.get("HY_MEMORY_EMBEDDING_SEND_DIMENSIONS"), False),
        llm_base_url=(env.get("HY_MEMORY_LLM_BASE_URL") or "").strip(),
        llm_api_key=SecretStr(env.get("HY_MEMORY_LLM_API_KEY") or ""),
        llm_model=(env.get("HY_MEMORY_LLM_MODEL") or "").strip(),
        embedding_base_url=(env.get("HY_MEMORY_EMBEDDING_BASE_URL") or "").strip(),
        embedding_api_key=SecretStr(env.get("HY_MEMORY_EMBEDDING_API_KEY") or ""),
        embedding_model=(env.get("HY_MEMORY_EMBEDDING_MODEL") or "").strip(),
        embedding_dims=_parse_optional_int(env.get("HY_MEMORY_EMBEDDING_DIMS")),
    )
    if settings.entrance_pass_file:
        validate_and_load_http_entrance_pass(settings.entrance_pass_file)
    return settings
