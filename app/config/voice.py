"""presence 实时语音运行时配置（未启用时零网络调用，不阻断 /health 启动）。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator

from .entrance import (
    normalize_optional_path,
    resolve_module_pass_file,
    validate_voice_entrance_pass,
)
from .env import load_raw_env
from .wisp import _parse_bool


class VoiceSettings(BaseModel):
    """强类型 VOICE_* 配置，密钥严格使用 SecretStr 并排除出序列化输出。"""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    enabled: bool = Field(default=False)
    entrance_pass_file: str = Field(default="")
    asr_provider: str = Field(default="")
    tts_provider: str = Field(default="")
    vad_provider: str = Field(default="silero")
    asr_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    tts_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    asr_model: str = Field(default="")
    tts_model: str = Field(default="")
    vad_model_path: str = Field(default="")
    max_concurrent_sessions: int = Field(default=20, ge=1, le=200)
    ws_ticket_ttl_seconds: int = Field(default=30, ge=5, le=120)

    @field_validator("entrance_pass_file", mode="before")
    @classmethod
    def _expand_pass_file(cls, value: object) -> str:
        return normalize_optional_path(value if isinstance(value, str) else None)

    @model_validator(mode="after")
    def _validate_voice_settings(self) -> "VoiceSettings":
        if self.entrance_pass_file and (
            self.asr_api_key.get_secret_value().strip()
            or self.tts_api_key.get_secret_value().strip()
        ):
            raise ValueError(
                "VOICE 通行证文件与显式 VOICE_ASR_API_KEY / VOICE_TTS_API_KEY 互斥，请仅配置一种凭据源。"
            )
        return self


def load_voice_settings(env_file: str | Path | None = None) -> VoiceSettings:
    """从 .env 与进程环境变量加载 VOICE_* 配置。"""
    env = load_raw_env(env_file)
    pass_file = resolve_module_pass_file(env, module_key="VOICE_ENTRANCE_PASS_FILE")
    settings = VoiceSettings(
        enabled=_parse_bool(env.get("VOICE_ENABLED"), False),
        entrance_pass_file=pass_file,
        asr_provider=(env.get("VOICE_ASR_PROVIDER") or "").strip().lower(),
        tts_provider=(env.get("VOICE_TTS_PROVIDER") or "").strip().lower(),
        vad_provider=(env.get("VOICE_VAD_PROVIDER") or "silero").strip().lower(),
        asr_api_key=SecretStr(env.get("VOICE_ASR_API_KEY") or ""),
        tts_api_key=SecretStr(env.get("VOICE_TTS_API_KEY") or ""),
        asr_model=(env.get("VOICE_ASR_MODEL") or "").strip(),
        tts_model=(env.get("VOICE_TTS_MODEL") or "").strip(),
        vad_model_path=(env.get("VOICE_VAD_MODEL_PATH") or "").strip(),
        max_concurrent_sessions=int(env.get("VOICE_MAX_CONCURRENT_SESSIONS") or 20),
        ws_ticket_ttl_seconds=int(env.get("VOICE_WS_TICKET_TTL_SECONDS") or 30),
    )
    if settings.entrance_pass_file:
        validate_voice_entrance_pass(settings.entrance_pass_file)
    return settings
