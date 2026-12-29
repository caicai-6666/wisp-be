"""配置规范化、健康探针、OpenAPI 与脱敏 422 测试。"""

from __future__ import annotations

from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel, ValidationError

from app.config import (
    APPLICATION_PREFIX,
    DEFAULT_API_PREFIX,
    PROJECT_ROOT,
    load_settings,
    normalize_api_prefix,
)
from app.config.llm import LLMSettings, load_llm_settings
from app.config.mcp_conch import (
    DEFAULT_MCP_CONCH_BASE_URL,
    McpConchSettings,
    load_mcp_conch_settings,
)
from app.main import create_app


def test_prefix_normalization() -> None:
    assert APPLICATION_PREFIX == "/artisan-engine/wisp"
    assert DEFAULT_API_PREFIX == "/artisan-engine/wisp/api"
    assert normalize_api_prefix(None) == "/artisan-engine/wisp/api"
    assert normalize_api_prefix("") == "/artisan-engine/wisp/api"
    assert normalize_api_prefix("artisan-engine/wisp/api/") == "/artisan-engine/wisp/api"
    assert normalize_api_prefix("//artisan-engine//wisp/api//") == "/artisan-engine/wisp/api"
    for bad_prefix in (
        "/artisan-engine/wisp/artisan-engine/wisp/api",
        "/artisan-engine/wisp/api/artisan-engine/wisp/api",
        "/artisan-engine/wisp/api/api",
    ):
        with pytest.raises(ValueError):
            normalize_api_prefix(bad_prefix)


def test_load_settings_uses_env_file_and_process_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "APP_PORT=10001\n"
        "APP_PATH_PREFIX=/artisan-engine/wisp/api\n"
        "MYSQL_HOST=127.0.0.1\n"
        "MYSQL_PORT=10306\n"
        "MYSQL_DATABASE=wisp\n"
        "MYSQL_USER=wisp\n"
        "MYSQL_PASSWORD=super-secret-placeholder\n"
        "AUTH_SECRET_KEY=top-secret-placeholder\n"
        "WISP_GUIDANCE_MAX_ACTIVE=7\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("APP_PORT", "10002")
    monkeypatch.delenv("APP_PATH_PREFIX", raising=False)
    for key in (
        "WISP_MCP_CONCH_ENABLED",
        "WISP_MCP_CONCH_BASE_URL",
        "WISP_MCP_CONCH_FILES_BASE_URL",
        "WISP_MCP_CONCH_TIMEOUT_SECONDS",
        "WISP_MCP_CONCH_CALLER_APP",
        "WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS",
        "WISP_MCP_CONCH_MAX_OUTPUT_FILES",
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS",
        "WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE",
    ):
        monkeypatch.delenv(key, raising=False)
    settings = load_settings(env_file)
    assert settings.app.port == 10002
    assert settings.app.path_prefix == "/artisan-engine/wisp/api"
    assert settings.app.data_dir == (PROJECT_ROOT / "data").resolve()
    assert settings.wisp.guidance_max_active == 7
    assert settings.mcp_conch.base_url == "http://127.0.0.1:11100/artisan-engine/forge"
    assert settings.mcp_conch.artifact_auto_convert_enabled is False
    assert settings.mcp_conch.artifact_convert_sync_wait_seconds == 15.0
    assert settings.mcp_conch.artifact_convert_allow_sensitive is False
    dumped = settings.model_dump_json()
    assert "super-secret-placeholder" not in dumped
    assert "top-secret-placeholder" not in dumped


class _EchoPayload(BaseModel):
    count: int


@pytest.mark.asyncio
async def test_health_openapi_and_redacted_422() -> None:
    app = create_app(manage_db_lifespan=False)

    @app.post("/artisan-engine/wisp/api/_test_validate")
    async def _test_validate(payload: _EchoPayload) -> dict[str, int]:
        return {"count": payload.count}

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        r1 = await client.get("/health")
        assert r1.status_code == 200
        assert r1.json() == {"status": "ok", "service": "wisp-be"}

        r2 = await client.get("/artisan-engine/wisp/api/health")
        assert r2.status_code == 200
        assert r2.json() == {"status": "ok", "service": "wisp-be"}

        openapi = await client.get("/openapi.json")
        assert openapi.status_code == 200
        paths = openapi.json()["paths"]
        assert "/health" in paths
        assert "/artisan-engine/wisp/api/health" in paths
        assert not any("/dev" in p for p in paths)

        bad = await client.post(
            "/artisan-engine/wisp/api/_test_validate",
            json={"count": "SENSITIVE_BAD_VALUE"},
        )
        assert bad.status_code == 422
        body = bad.text
        assert "SENSITIVE_BAD_VALUE" not in body
        assert "count" not in body
        assert bad.json()["code"] == "invalid_request"


def test_llm_context_window_tokens_early_validation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T-025 + T-031：LLM 默认 1M 窗口与 16K 生成上限，并保留 <= 8192、16000 上限与禁 v4-pro 早失败校验。"""
    default_llm = LLMSettings()
    assert default_llm.context_window_tokens == 1_000_000
    assert default_llm.max_completion_tokens == 16000
    assert LLMSettings(context_window_tokens=8193, max_completion_tokens=4096).context_window_tokens == 8193
    assert LLMSettings(context_window_tokens=32768, max_completion_tokens=8192).context_window_tokens == 32768
    assert LLMSettings(context_window_tokens=131072, max_completion_tokens=16000).context_window_tokens == 131072

    for invalid_window in (8192, 8000, 0):
        with pytest.raises(ValidationError):
            LLMSettings(context_window_tokens=invalid_window, max_completion_tokens=4096)

    # Entrance 主对话严格白名单仅放行 deepseek-flash，硬上限 16000 且必须 < context_window_tokens。
    with pytest.raises(ValidationError):
        LLMSettings(profile="entrance", max_completion_tokens=16001)
    with pytest.raises(ValidationError):
        LLMSettings(profile="entrance", context_window_tokens=16000, max_completion_tokens=16000)
    for bad_model in ("deepseek-v4-pro", "other-model", "qwen-max", "   ", "deepseek-flash "):
        with pytest.raises(ValidationError):
            LLMSettings(profile="entrance", model_name=bad_model)
    assert LLMSettings(profile="entrance", model_name="").is_configured is False
    assert LLMSettings(profile="entrance", model_name="deepseek-flash", base_url="https://example.invalid").is_configured is True
    assert LLMSettings(profile="standard_openai", model_name="other-model", context_window_tokens=131072, max_completion_tokens=32768).max_completion_tokens == 32768

    for key in (
        "ENTRANCE_PASS_FILE",
        "LLM_ENTRANCE_PASS_FILE",
        "LLM_BASE_URL",
        "LLM_API_KEY",
        "LLM_PROFILE",
        "LLM_MODEL_NAME",
        "LLM_CONTEXT_WINDOW_TOKENS",
        "LLM_MAX_COMPLETION_TOKENS",
    ):
        monkeypatch.delenv(key, raising=False)

    env_file = tmp_path / ".env"
    env_file.write_text("LLM_CONTEXT_WINDOW_TOKENS=8192\nLLM_MAX_COMPLETION_TOKENS=4096\n", encoding="utf-8")
    with pytest.raises(ValidationError):
        load_llm_settings(env_file)

    env_file.write_text("LLM_CONTEXT_WINDOW_TOKENS=   \nLLM_MAX_COMPLETION_TOKENS=   \n", encoding="utf-8")
    loaded = load_llm_settings(env_file)
    assert loaded.context_window_tokens == 1_000_000
    assert loaded.max_completion_tokens == 16000


def test_entrance_pass_file_expansion_priority_mutual_exclusion_and_mode_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T-031：合成 0600/0644 假通行证校验 ~ 展开、模块覆盖优先级、互斥早失败与零敏感回显。"""
    import os
    from app.config import load_hy_memory_settings, load_voice_settings

    fake_home = tmp_path / "home"
    pass_dir = fake_home / ".config" / "artisan"
    pass_dir.mkdir(parents=True)

    fake_host_top = "gateway-top.example.invalid"
    fake_host_mod = "gateway-mod.example.invalid"
    fake_key_top = "aep_" + ("T" * 43)
    fake_key_mod = "aep_" + ("M" * 43)

    top_pass = pass_dir / "top-pass"
    top_pass.write_text(f"ENTRANCE_ADDRESS=https://{fake_host_top}\nENTRANCE_PASS={fake_key_top}\n", encoding="utf-8")
    os.chmod(top_pass, 0o600)

    mod_pass = pass_dir / "mod-pass"
    mod_pass.write_text(f"ENTRANCE_ADDRESS=https://{fake_host_mod}\nENTRANCE_PASS={fake_key_mod}\n", encoding="utf-8")
    os.chmod(mod_pass, 0o600)

    bad_mode_pass = pass_dir / "bad-mode-pass"
    bad_mode_pass.write_text(f"ENTRANCE_ADDRESS=https://{fake_host_top}\nENTRANCE_PASS={fake_key_top}\n", encoding="utf-8")
    os.chmod(bad_mode_pass, 0o644)

    monkeypatch.setenv("HOME", str(fake_home))
    for key in (
        "ENTRANCE_PASS_FILE",
        "LLM_ENTRANCE_PASS_FILE",
        "LLM_BASE_URL",
        "LLM_API_KEY",
        "LLM_MODEL_NAME",
        "LLM_PROFILE",
        "HY_MEMORY_ENTRANCE_PASS_FILE",
        "HY_MEMORY_LLM_BASE_URL",
        "HY_MEMORY_LLM_API_KEY",
        "HY_MEMORY_LLM_MODEL",
        "HY_MEMORY_LLM_PROTOCOL",
        "HY_MEMORY_EMBEDDING_BASE_URL",
        "HY_MEMORY_EMBEDDING_API_KEY",
        "VOICE_ENTRANCE_PASS_FILE",
        "VOICE_ASR_API_KEY",
        "VOICE_TTS_API_KEY",
    ):
        monkeypatch.delenv(key, raising=False)

    env_file = tmp_path / ".env"
    env_file.write_text(
        "ENTRANCE_PASS_FILE=~/.config/artisan/top-pass\n"
        "LLM_ENTRANCE_PASS_FILE=~/.config/artisan/mod-pass\n"
        "LLM_MODEL_NAME=deepseek-flash\n"
        "HY_MEMORY_LLM_PROTOCOL=entrance\n"
        "HY_MEMORY_LLM_MODEL=deepseek-flash\n",
        encoding="utf-8",
    )
    llm_cfg = load_llm_settings(env_file)
    hm_cfg = load_hy_memory_settings(env_file)
    voice_cfg = load_voice_settings(env_file)

    assert llm_cfg.entrance_pass_file == str(mod_pass)
    assert llm_cfg.is_configured is True
    assert hm_cfg.entrance_pass_file == str(top_pass)
    assert hm_cfg.llm_protocol == "entrance"
    assert hm_cfg.embedding_send_dimensions is False
    assert voice_cfg.entrance_pass_file == str(top_pass)

    # settings 序列化绝不泄露通行证解析出的假域名或假令牌。
    for dumped in (llm_cfg.model_dump_json(), hm_cfg.model_dump_json(), voice_cfg.model_dump_json()):
        assert fake_host_top not in dumped and fake_host_mod not in dumped
        assert fake_key_top not in dumped and fake_key_mod not in dumped

    # 互斥凭据早失败（不回显凭据原文）。
    for bad_env in (
        f"ENTRANCE_PASS_FILE={top_pass}\nLLM_BASE_URL=https://{fake_host_top}\n",
        f"ENTRANCE_PASS_FILE={top_pass}\nLLM_API_KEY={fake_key_top}\n",
    ):
        env_file.write_text(bad_env, encoding="utf-8")
        with pytest.raises(ValidationError) as exc_info:
            load_llm_settings(env_file)
        assert fake_key_top not in str(exc_info.value)

    env_file.write_text(
        f"ENTRANCE_PASS_FILE={top_pass}\nHY_MEMORY_EMBEDDING_API_KEY={fake_key_top}\n",
        encoding="utf-8",
    )
    with pytest.raises(ValidationError) as hm_exc:
        load_hy_memory_settings(env_file)
    assert fake_key_top not in str(hm_exc.value)

    env_file.write_text(
        f"ENTRANCE_PASS_FILE={top_pass}\nVOICE_TTS_API_KEY={fake_key_top}\n",
        encoding="utf-8",
    )
    with pytest.raises(ValidationError) as v_exc:
        load_voice_settings(env_file)
    assert fake_key_top not in str(v_exc.value)

    # HY_MEMORY 与 LLM 在 Entrance/通行证模式下严格白名单仅放行 deepseek-flash，防协议绕过。
    for bad_model in ("deepseek-v4-pro", "other-model", "qwen-max"):
        env_file.write_text(
            f"ENTRANCE_PASS_FILE={top_pass}\nHY_MEMORY_LLM_PROTOCOL=entrance\nHY_MEMORY_LLM_MODEL={bad_model}\n",
            encoding="utf-8",
        )
        with pytest.raises(ValidationError):
            load_hy_memory_settings(env_file)

    from app.config.llm import LLMSettings as _LLMSettings
    from app.config.voice import VoiceSettings as _VoiceSettings
    from app.config.wisp import HyMemorySettings as _HyMemorySettings

    for bad_direct_model in ("deepseek-v4-pro", "other-model", "qwen-max", "   ", "deepseek-flash "):
        with pytest.raises(ValidationError):
            _HyMemorySettings(llm_protocol="entrance", llm_model=bad_direct_model)

    # 通行证模式下禁止借切换非 entrance 协议绕过白名单。
    for bad_kwargs in (
        {"entrance_pass_file": str(top_pass), "profile": "standard_openai", "model_name": "other-model"},
        {"entrance_pass_file": str(top_pass), "profile": "standard_openai", "model_name": ""},
        {"entrance_pass_file": str(top_pass), "profile": "entrance", "model_name": "other-model"},
    ):
        with pytest.raises(ValidationError):
            _LLMSettings(**bad_kwargs)

    for bad_hm_kwargs in (
        {"entrance_pass_file": str(top_pass), "llm_protocol": "vllm", "llm_model": "other-model"},
        {"entrance_pass_file": str(top_pass), "llm_protocol": "openai_compatible", "llm_model": "deepseek-flash"},
        {"entrance_pass_file": str(top_pass), "llm_protocol": "entrance", "llm_model": "other-model"},
    ):
        with pytest.raises(ValidationError):
            _HyMemorySettings(**bad_hm_kwargs)

    # 显式模块级 HY_MEMORY_ENTRANCE_PASS_FILE 且非 entrance 协议须早失败。
    env_file.write_text(
        f"HY_MEMORY_ENTRANCE_PASS_FILE={mod_pass}\nHY_MEMORY_LLM_PROTOCOL=vllm\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        load_hy_memory_settings(env_file)

    # 保留未配置待命与非 Entrance 直连兼容。
    assert _HyMemorySettings(llm_protocol="entrance").llm_model == ""
    assert _HyMemorySettings(entrance_pass_file=str(top_pass), llm_protocol="vllm", llm_model="").llm_model == ""
    assert _HyMemorySettings(llm_protocol="vllm", llm_model="other-model").llm_model == "other-model"
    assert _HyMemorySettings(llm_protocol="openai_compatible", llm_model="other-model").llm_model == "other-model"
    env_file.write_text(
        f"ENTRANCE_PASS_FILE={top_pass}\nHY_MEMORY_LLM_PROTOCOL=vllm\nHY_MEMORY_LLM_MODEL=\n",
        encoding="utf-8",
    )
    assert load_hy_memory_settings(env_file).llm_model == ""

    # 短合成值直接构造 ValidationError 零回显（不依赖 Pydantic 截断）。
    short_pass = "/tmp/p1"
    short_url = "https://gw.io"
    short_key = "k9x2"
    with pytest.raises(ValidationError) as llm_val_exc:
        _LLMSettings(entrance_pass_file=short_pass, base_url=short_url, api_key=short_key)  # type: ignore[arg-type]
    llm_err_text = str(llm_val_exc.value)
    assert short_pass not in llm_err_text and short_url not in llm_err_text and short_key not in llm_err_text

    with pytest.raises(ValidationError) as hm_val_exc:
        _HyMemorySettings(entrance_pass_file=short_pass, embedding_base_url=short_url, embedding_api_key=short_key)  # type: ignore[arg-type]
    hm_err_text = str(hm_val_exc.value)
    assert short_pass not in hm_err_text and short_url not in hm_err_text and short_key not in hm_err_text

    with pytest.raises(ValidationError) as voice_val_exc:
        _VoiceSettings(entrance_pass_file=short_pass, asr_api_key=short_key, tts_api_key="t7z1")  # type: ignore[arg-type]
    voice_err_text = str(voice_val_exc.value)
    assert short_pass not in voice_err_text and short_key not in voice_err_text and "t7z1" not in voice_err_text

    # 非 0600 文件早失败且错误文案零泄漏。
    env_file.write_text(f"ENTRANCE_PASS_FILE={bad_mode_pass}\n", encoding="utf-8")
    for loader in (load_llm_settings, load_hy_memory_settings, load_voice_settings):
        with pytest.raises(ValueError) as perm_exc:
            loader(env_file)
        assert fake_host_top not in str(perm_exc.value)
        assert fake_key_top not in str(perm_exc.value)


def test_forge_default_url_and_artifact_auto_convert_config_validation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T-056：校验默认 Forge 地址 /artisan-engine/forge、显式 /artisan-engine/mcp 覆写兼容及 3 项自动转换配置正反向校验。"""
    for key in (
        "WISP_MCP_CONCH_ENABLED",
        "WISP_MCP_CONCH_BASE_URL",
        "WISP_MCP_CONCH_FILES_BASE_URL",
        "WISP_MCP_CONCH_TIMEOUT_SECONDS",
        "WISP_MCP_CONCH_CALLER_APP",
        "WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS",
        "WISP_MCP_CONCH_MAX_OUTPUT_FILES",
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS",
        "WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE",
    ):
        monkeypatch.delenv(key, raising=False)

    assert DEFAULT_MCP_CONCH_BASE_URL == "http://127.0.0.1:11100/artisan-engine/forge"

    env_file = tmp_path / ".env"
    env_file.write_text(
        "MYSQL_PASSWORD=placeholder\nAUTH_SECRET_KEY=placeholder-secret-key-32-chars\n",
        encoding="utf-8",
    )
    defaults = load_settings(env_file).mcp_conch
    assert defaults.enabled is False
    assert defaults.base_url == "http://127.0.0.1:11100/artisan-engine/forge"
    assert defaults.resolved_files_base_url == "http://127.0.0.1:11100/artisan-engine/forge/files"
    assert defaults.artifact_auto_convert_enabled is False
    assert defaults.artifact_convert_sync_wait_seconds == 15.0
    assert defaults.artifact_convert_allow_sensitive is False

    # 正向：开启 Forge 与自动转换 + 显式等待秒数 + 敏感放行 + 空白等待秒数回退默认值
    env_file.write_text(
        "WISP_MCP_CONCH_ENABLED=true\n"
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true\n"
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=25.5\n"
        "WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE=true\n",
        encoding="utf-8",
    )
    enabled_cfg = load_mcp_conch_settings(env_file)
    assert enabled_cfg.enabled is True
    assert enabled_cfg.base_url == "http://127.0.0.1:11100/artisan-engine/forge"
    assert enabled_cfg.artifact_auto_convert_enabled is True
    assert enabled_cfg.artifact_convert_sync_wait_seconds == 25.5
    assert enabled_cfg.artifact_convert_allow_sensitive is True

    env_file.write_text(
        "WISP_MCP_CONCH_ENABLED=true\n"
        "WISP_MCP_CONCH_BASE_URL=http://127.0.0.1:11100/artisan-engine/mcp\n"
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true\n"
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=   \n",
        encoding="utf-8",
    )
    compat_cfg = load_mcp_conch_settings(env_file)
    assert compat_cfg.base_url == "http://127.0.0.1:11100/artisan-engine/mcp"
    assert compat_cfg.resolved_files_base_url == "http://127.0.0.1:11100/artisan-engine/mcp/files"
    assert compat_cfg.artifact_convert_sync_wait_seconds == 15.0

    for boundary_wait in (0.1, 300.0):
        assert (
            McpConchSettings(
                enabled=True,
                artifact_auto_convert_enabled=True,
                artifact_convert_sync_wait_seconds=boundary_wait,
            ).artifact_convert_sync_wait_seconds
            == boundary_wait
        )

    # 反向 1：开启自动转换但 WISP_MCP_CONCH_ENABLED=false（或省略）必须报错
    with pytest.raises(ValidationError):
        McpConchSettings(enabled=False, artifact_auto_convert_enabled=True)
    for bad_combo in (
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true\n",
        "WISP_MCP_CONCH_ENABLED=false\nWISP_ARTIFACT_AUTO_CONVERT_ENABLED=true\n",
    ):
        env_file.write_text(bad_combo, encoding="utf-8")
        with pytest.raises(ValidationError):
            load_settings(env_file)

    # 反向 2：等待秒数超范围（<=0 或 >300）或非有限值、非法布尔值必须报错
    for bad_wait in (0.0, -5.0, 300.1, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            McpConchSettings(artifact_convert_sync_wait_seconds=bad_wait)
    for bad_line in (
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=0\n",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=-1\n",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=300.1\n",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=nan\n",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=inf\n",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=abc\n",
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED=maybe\n",
        "WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE=2\n",
    ):
        env_file.write_text(bad_line, encoding="utf-8")
        with pytest.raises((ValueError, ValidationError)):
            load_mcp_conch_settings(env_file)
