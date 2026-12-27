"""配置规范化、健康探针、OpenAPI 与脱敏 422 测试。"""

from __future__ import annotations

from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel

from app.config import (
    APPLICATION_PREFIX,
    DEFAULT_API_PREFIX,
    PROJECT_ROOT,
    load_settings,
    normalize_api_prefix,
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
    settings = load_settings(env_file)
    assert settings.app.port == 10002
    assert settings.app.path_prefix == "/artisan-engine/wisp/api"
    assert settings.app.data_dir == (PROJECT_ROOT / "data").resolve()
    assert settings.wisp.guidance_max_active == 7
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
