"""T-056 离线全量自动化回归测试：原件自动转标准 PDF、PDFViewer 视觉阅读、实时权限防泄露与 Forge report_user_need。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import socket
import threading
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import asyncmy
import httpx
import pymupdf
import pytest
import uvicorn
from agent_core import ToolRegistry, schema_sql
from agent_core.core.tool.cache import CacheScope, bind_tool_cache
from agent_core.core.tool.hooks import ToolHookContext
from agent_core.core.tool.pdf_viewer import ViewPDFArguments
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS
from agent_core.core.tool.result import ToolPageReference, ToolPageUnavailable
from agent_core.inbox import build_read_inbox_messages_tool
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from app.agent.employee_finder import EmployeeFinderRunner, MySQLEmployeeSearchBackend
from app.agent.relay_miner.contracts import RelayMinerRunOptions
from app.agent.relay_miner.tool import (
    ClosureVerdict,
    FrozenAvatarPool,
    Stage2Submission,
    TraceDecision,
    build_closure_verifier_tools,
    build_global_miner_tools,
    build_relay_tracer_tools,
    build_stage2_investigator_tools,
)
from app.agent.wisp import WispAgentManager
from app.agent.wisp.tool import (
    build_artifact_pdf_viewer_and_tool,
    build_background_guidance_tools,
    build_frozen_avatar_custom_tools,
    build_report_user_need_tool,
    build_restricted_relay_eval_tools,
    sanitize_caller_role,
)
from app.config import PROJECT_ROOT, Settings, load_raw_env
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.mcp_conch import (
    DEFAULT_MCP_CONCH_BASE_URL,
    McpConchSettings,
    load_mcp_conch_settings,
)
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mcp_conch import (
    ConchCallResult,
    ConchOutputFileInfo,
    DownloadedFile,
    MCP_PROTOCOL_VERSION,
    McpConchClient,
    ReportUserNeedResult,
    StagedFileInfo,
)
from app.infrastructure.mysql import (
    EXPECTED_ALL_TABLES,
    MySQLResource,
    get_all_baseline_ddl_statements,
)
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.artifact_render import ArtifactRenderService
from app.service.auth import RedisSessionStore
from app.service.client_events import ClientEventHub
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from app.tool.common import validate_tool_definitions, validate_tool_schemas
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_API = "/artisan-engine/wisp/api"
_SECRET = "t056-artifact-pdf-viewer-secret-32b"
_FORGE_PREFIX = "/artisan-engine/forge"
_FORBIDDEN_ALL_TOOL_IDENTITY_FIELDS = frozenset({"owner_employee_id", "wisp_tree_id", "auth_subject"})
_PUBLIC_FILTER_ALLOWLIST: dict[str, frozenset[str]] = {
    "list_public_artifacts": frozenset({"owner_employee_id"}),
}
_FORBIDDEN_USER_NEED_FIELDS = frozenset(
    {"owner_employee_id", "wisp_tree_id", "auth_subject", "caller_role", "caller_app"}
)
_EXCLUDED_RESTRICTED_TOOLS = frozenset({"view_artifact_pdf", "artisan_conch", "report_user_need"})


def _closed_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _split_sql_file_statements(sql_text: str) -> list[str]:
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def _build_pre_010_schema_sql(sql_002: str) -> str:
    """将最新 002-wisp-schema.sql 精确还原为迁移 010 之前的 wisp_artifacts 结构。"""
    added_block = (
        "    render_status VARCHAR(24) NOT NULL DEFAULT 'skipped',\n"
        "    rendered_storage_uri VARCHAR(512) NULL,\n"
        "    rendered_mime_type VARCHAR(128) NULL,\n"
        "    rendered_size_bytes BIGINT UNSIGNED NULL,\n"
        "    rendered_sha256 CHAR(64) COLLATE utf8mb4_bin NULL,\n"
        "    rendered_page_count INT UNSIGNED NULL,\n"
        "    render_workflow_id VARCHAR(128) COLLATE utf8mb4_bin NULL,\n"
        "    render_gap_id VARCHAR(64) COLLATE utf8mb4_bin NULL,\n"
        "    render_error_code VARCHAR(64) COLLATE utf8mb4_bin NULL,\n"
        "    rendered_at DATETIME(6) NULL,\n"
    )
    assert added_block in sql_002, "未能在 002-wisp-schema.sql 中定位 010 新增的 10 个渲染列"
    return sql_002.replace(added_block, "", 1)


def _make_multipage_pdf(
    pages: Sequence[tuple[str, tuple[float, float, float]]] = (
        ("T056 PAGE 1 - ALPHA HEADER", (0.85, 0.2, 0.2)),
        ("T056 PAGE 2 - BETA CONTENT", (0.2, 0.7, 0.25)),
        ("T056 PAGE 3 - GAMMA SUMMARY", (0.2, 0.35, 0.85)),
    ),
) -> bytes:
    """使用 PyMuPDF 现场生成包含不同色块与文字特征的真实多页 PDF 字节。"""
    doc = pymupdf.open()
    try:
        for idx, (label, rgb) in enumerate(pages, 1):
            page = doc.new_page(width=420, height=595)
            page.draw_rect(pymupdf.Rect(30, 30, 390, 120), color=rgb, fill=rgb)
            page.draw_circle(pymupdf.Point(90 + idx * 65, 280), 40 + idx * 8, color=rgb, fill=rgb)
            page.insert_text(pymupdf.Point(45, 180), label, fontsize=18, color=(0.05, 0.05, 0.05))
            page.insert_text(
                pymupdf.Point(45, 220),
                f"Distinct visual signature for page #{idx} / total {len(pages)}",
                fontsize=12,
                color=(0.15, 0.15, 0.15),
            )
        return bytes(doc.tobytes())
    finally:
        doc.close()


def _make_cjk_multipage_pdf(page_texts: Sequence[str]) -> bytes:
    """使用 PyMuPDF（内置 china-s 字体）生成可稳定抽取中文与 ASCII 正文的真实多页 PDF。"""
    doc = pymupdf.open()
    try:
        for idx, text in enumerate(page_texts, 1):
            page = doc.new_page(width=420, height=595)
            page.insert_text(
                pymupdf.Point(45, 90),
                f"Page {idx}",
                fontsize=14,
                color=(0.1, 0.1, 0.1),
            )
            page.insert_text(
                pymupdf.Point(45, 140),
                text,
                fontsize=14,
                fontname="china-s",
                color=(0.05, 0.05, 0.05),
            )
        return bytes(doc.tobytes())
    finally:
        doc.close()


def _sse_jsonrpc_frame(payload: dict[str, Any]) -> bytes:
    return f"event: message\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode("utf-8")


def _structured_call_result(
    structured: dict[str, Any],
    *,
    is_error: bool = False,
    content_text: str | None = None,
) -> dict[str, Any]:
    text = content_text if content_text is not None else json.dumps(structured, ensure_ascii=False)
    return {
        "content": [{"type": "text", "text": text}],
        "structuredContent": structured,
        "isError": is_error,
    }


def _assert_no_schema_titles(node: Any, *, in_properties: bool = False) -> None:
    if isinstance(node, dict):
        if not in_properties:
            assert "title" not in node, f"发现残留 Schema title 元数据：{node!r}"
        for key, value in node.items():
            _assert_no_schema_titles(value, in_properties=(key == "properties"))
    elif isinstance(node, list):
        for item in node:
            _assert_no_schema_titles(item, in_properties=False)


def _parse_sse_events(raw_sse: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    current_event = "message"
    data_lines: list[str] = []
    for line in raw_sse.splitlines():
        if not line.strip():
            if data_lines:
                raw_data = "\n".join(data_lines)
                try:
                    parsed = json.loads(raw_data)
                except ValueError:
                    parsed = {"raw": raw_data}
                events.append((current_event, parsed))
            current_event = "message"
            data_lines = []
            continue
        if line.startswith("event:"):
            current_event = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    if data_lines:
        raw_data = "\n".join(data_lines)
        try:
            parsed = json.loads(raw_data)
        except ValueError:
            parsed = {"raw": raw_data}
        events.append((current_event, parsed))
    return events


def _extract_image_urls(messages: list[dict[str, Any]]) -> list[str]:
    urls: list[str] = []
    for msg in messages:
        content = msg.get("content")
        if isinstance(content, list):
            for part in content:
                if isinstance(part, dict) and part.get("type") == "image_url":
                    img = part.get("image_url")
                    if isinstance(img, dict) and isinstance(img.get("url"), str):
                        urls.append(img["url"])
    return urls


def _find_tool_messages(messages: list[dict[str, Any]], tool_name: str) -> list[dict[str, Any]]:
    call_ids: set[str] = set()
    for msg in messages:
        if msg.get("role") != "assistant":
            continue
        for tc in msg.get("tool_calls") or []:
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
            if fn.get("name") == tool_name and tc.get("id"):
                call_ids.add(str(tc["id"]))
    return [
        msg
        for msg in messages
        if msg.get("role") == "tool"
        and (msg.get("name") == tool_name or str(msg.get("tool_call_id") or "") in call_ids)
    ]


def _make_settings(
    mysql: MySQLResource,
    tmp_path: Path,
    *,
    redis: RedisResource | None = None,
    mcp_conch: McpConchSettings | None = None,
    artifact_max_upload_bytes: int = 20 * 1024 * 1024,
) -> Settings:
    kwargs: dict[str, Any] = {
        "app": AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        "mysql": mysql.settings,
        "auth": AuthSettings(session_ttl_seconds=604800),
        "wisp": WispPolicySettings(
            max_hops=3,
            guidance_max_active=5,
            artifact_max_upload_bytes=artifact_max_upload_bytes,
        ),
        "hy_memory": HyMemorySettings(
            storage_dir=tmp_path / "hm",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        ),
        "llm": LLMSettings(),
        "mcp_conch": mcp_conch or McpConchSettings(),
    }
    if redis is not None:
        kwargs["redis"] = redis.settings
    return Settings(**kwargs)


def _build_manager_env(
    mysql: MySQLResource,
    tmp_path: Path,
    *,
    mcp_conch: McpConchSettings | None = None,
    mcp_conch_client: McpConchClient | None = None,
    chat: FakeChatProvider | None = None,
    artifact_max_upload_bytes: int = 20 * 1024 * 1024,
) -> dict[str, Any]:
    settings = _make_settings(
        mysql,
        tmp_path,
        mcp_conch=mcp_conch,
        artifact_max_upload_bytes=artifact_max_upload_bytes,
    )
    emp_repo = EmployeeRepository(mysql)
    art_repo = ArtifactRepository(mysql)
    note_repo = WorkNoteRepository(mysql)
    relay_repo = RelayRepository(mysql, max_hops=settings.wisp.max_hops)
    guide_repo = GuidanceNoteRepository(mysql, max_active=settings.wisp.guidance_max_active)
    hub = ClientEventHub()
    art_svc = ArtifactService(
        art_repo,
        data_dir=settings.app.data_dir,
        policy=settings.wisp,
        client_event_hub=hub,
    )
    note_svc = WorkNoteService(
        note_repo,
        data_dir=settings.app.data_dir,
        policy=settings.wisp,
        artifact_service=art_svc,
    )
    relay_svc = RelayService(emp_repo, relay_repo, policy=settings.wisp, artifact_service=art_svc)
    guide_svc = GuidanceNoteService(guide_repo)
    chat_provider = chat or FakeChatProvider()
    manager = WispAgentManager(
        settings=settings,
        mysql=mysql,
        employee_repo=emp_repo,
        relay_repo=relay_repo,
        work_note_service=note_svc,
        artifact_service=art_svc,
        relay_service=relay_svc,
        guidance_service=guide_svc,
        chat_provider=chat_provider,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        client_event_hub=hub,
        mcp_conch_client=mcp_conch_client,
    )
    manager.start()
    return {
        "settings": settings,
        "emp_repo": emp_repo,
        "art_repo": art_repo,
        "note_repo": note_repo,
        "relay_repo": relay_repo,
        "guide_repo": guide_repo,
        "art_svc": art_svc,
        "note_svc": note_svc,
        "relay_svc": relay_svc,
        "guide_svc": guide_svc,
        "hub": hub,
        "chat": chat_provider,
        "manager": manager,
    }


async def _execute_pdf_tool_in_scope(
    tool: Any,
    session_cache: CacheScope,
    *,
    file_id: str,
    page_number: int | None = None,
) -> Any:
    """在真实 CacheScope 事务边界内执行 view_artifact_pdf，并按框架语义提交缓存与 after_commit。"""
    args = tool.arguments_model(file_id=file_id, page_number=page_number)
    with bind_tool_cache(tool, task_cache=None, session_cache=session_cache) as accessor:
        execution = await tool.executor(args)
        for hook in tool.hooks:
            execution = await hook(args, execution, ToolHookContext())
        if execution.result.status == "succeeded":
            accessor.commit()
            if execution.after_commit is not None:
                execution.after_commit()
    return execution


async def _mark_artifact_ready_with_pdf(
    art_repo: ArtifactRepository,
    art_svc: ArtifactService,
    *,
    owner_employee_id: str,
    artifact_id: str,
    pdf_bytes: bytes,
    page_count: int = 3,
) -> Any:
    rendered_path = art_svc.write_rendered_pdf_atomic(
        owner_employee_id=owner_employee_id,
        artifact_id=artifact_id,
        pdf_bytes=pdf_bytes,
    )
    updated = await art_repo.update_render_state(
        owner_employee_id=owner_employee_id,
        artifact_id=artifact_id,
        render_status="ready",
        rendered_storage_uri=f"file://{rendered_path}",
        rendered_mime_type="application/pdf",
        rendered_size_bytes=len(pdf_bytes),
        rendered_sha256=hashlib.sha256(pdf_bytes).hexdigest(),
        rendered_page_count=page_count,
        render_workflow_id="wf-ready-direct",
        mark_rendered_now=True,
    )
    assert updated is not None
    return updated


class _FakeForgeServer:
    """运行在本机回环随机端口上的离线假 Forge MCP 服务（挂载 /artisan-engine/forge + /files，支持 SSE/JSON 与双会话域）。"""

    def __init__(self) -> None:
        self.app = FastAPI()
        self.port = 0
        self.init_requests: list[dict[str, Any]] = []
        self.notif_requests: list[dict[str, Any]] = []
        self.tool_calls: list[dict[str, Any]] = []
        self.deleted_sessions: list[dict[str, Any]] = []
        self.uploads: list[dict[str, Any]] = []
        self.downloads: list[str] = []
        self.deleted_files: list[str] = []
        self.staged_files: dict[str, tuple[str, bytes, str]] = {}
        self.output_files: dict[str, tuple[str, bytes, str]] = {}
        self.download_handlers: dict[str, Callable[[], Awaitable[Response] | Response]] = {}
        self.upload_handler: Callable[[str, bytes, str], Awaitable[Response]] | None = None
        self.conch_handler: Callable[[dict[str, Any], dict[str, str]], Awaitable[Response]] | None = None
        self.user_need_handler: Callable[[dict[str, Any], dict[str, str]], Awaitable[Response]] | None = None
        self._session_seq = 0
        self._sse_sessions: set[str] = set()
        self._json_sessions: set[str] = set()
        self._register_routes()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}{_FORGE_PREFIX}"

    @property
    def files_base_url(self) -> str:
        return f"{self.base_url}/files"

    def _select_session_bucket(self, body: dict[str, Any]) -> tuple[str, set[str]]:
        params = body.get("params")
        meta = params.get("_meta") if isinstance(params, dict) else None
        if isinstance(meta, dict) and meta.get("progressToken") is not None:
            return ("sse_manager", self._sse_sessions)
        return ("json_manager", self._json_sessions)

    def _register_routes(self) -> None:
        @self.app.post(_FORGE_PREFIX)
        async def _forge_mcp_post(request: Request) -> Response:
            body = await request.json()
            headers = {k.lower(): v for k, v in request.headers.items()}
            method = body.get("method")
            manager_name, bucket = self._select_session_bucket(body)

            if method == "initialize":
                self._session_seq += 1
                sid = f"{manager_name}-sess-{self._session_seq}-{uuid.uuid4().hex[:6]}"
                bucket.add(sid)
                self.init_requests.append(
                    {"manager": manager_name, "body": body, "headers": headers, "session_id": sid}
                )
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {
                            "protocolVersion": MCP_PROTOCOL_VERSION,
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "fake-forge", "version": "0.2.0"},
                        },
                    },
                    headers={"Mcp-Session-Id": sid},
                )

            if method == "notifications/initialized":
                sid = headers.get("mcp-session-id")
                if not sid or sid not in bucket:
                    return JSONResponse(status_code=404, content={"error": "session domain mismatch"})
                self.notif_requests.append({"manager": manager_name, "body": body, "headers": headers})
                return Response(status_code=202)

            if method == "tools/call":
                sid = headers.get("mcp-session-id")
                if not sid or sid not in bucket:
                    return JSONResponse(status_code=404, content={"error": "session domain mismatch"})
                params = body.get("params") or {}
                tool_name = params.get("name")
                self.tool_calls.append(
                    {
                        "manager": manager_name,
                        "tool_name": tool_name,
                        "body": body,
                        "headers": headers,
                    }
                )
                if tool_name == "report_user_need" and self.user_need_handler is not None:
                    return await self.user_need_handler(body, headers)
                if tool_name == "artisan_conch" and self.conch_handler is not None:
                    return await self.conch_handler(body, headers)
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "completed",
                                "workflow_id": "wf-forge-default",
                                "capability": "general_chat",
                                "result": "默认完成",
                                "output_files": [],
                            }
                        ),
                    }
                )

            return JSONResponse(status_code=400, content={"error": f"unexpected method: {method}"})

        @self.app.delete(_FORGE_PREFIX)
        async def _forge_mcp_delete(request: Request) -> Response:
            headers = {k.lower(): v for k, v in request.headers.items()}
            sid = headers.get("mcp-session-id")
            self._json_sessions.discard(sid or "")
            self._sse_sessions.discard(sid or "")
            self.deleted_sessions.append({"headers": headers, "session_id": sid})
            return Response(status_code=204)

        @self.app.post(f"{_FORGE_PREFIX}/files")
        async def _forge_files_upload(request: Request) -> Response:
            form = await request.form()
            upload = form["file"]
            content_bytes = await upload.read()  # type: ignore[union-attr]
            filename = getattr(upload, "filename", "upload.bin") or "upload.bin"
            mime_type = getattr(upload, "content_type", "application/octet-stream") or "application/octet-stream"
            if self.upload_handler is not None:
                return await self.upload_handler(filename, content_bytes, mime_type)
            file_id = f"forge-fid-{len(self.uploads) + 1}-{uuid.uuid4().hex[:6]}"
            self.staged_files[file_id] = (filename, content_bytes, mime_type)
            self.uploads.append(
                {
                    "file_id": file_id,
                    "filename": filename,
                    "size": len(content_bytes),
                    "mime_type": mime_type,
                    "content_bytes": content_bytes,
                }
            )
            return JSONResponse(
                status_code=201,
                content={
                    "file_id": file_id,
                    "filename": filename,
                    "mime_type": mime_type,
                    "size_bytes": len(content_bytes),
                },
            )

        @self.app.get(f"{_FORGE_PREFIX}/files/{{file_id}}")
        async def _forge_files_download(file_id: str) -> Response:
            self.downloads.append(file_id)
            handler = self.download_handlers.get(file_id)
            if handler is not None:
                result = handler()
                if asyncio.iscoroutine(result):
                    return await result
                return result  # type: ignore[return-value]
            entry = self.output_files.get(file_id)
            if entry is None:
                return Response(status_code=404)
            filename, content_bytes, mime_type = entry
            return Response(
                content=content_bytes,
                media_type=mime_type,
                headers={"Content-Disposition": f'attachment; filename="{filename}"'},
            )

        @self.app.delete(f"{_FORGE_PREFIX}/files/{{file_id}}")
        async def _forge_files_delete(file_id: str) -> Response:
            self.deleted_files.append(file_id)
            self.staged_files.pop(file_id, None)
            return Response(status_code=204)


@asynccontextmanager
async def _run_fake_forge_server() -> AsyncIterator[_FakeForgeServer]:
    fake = _FakeForgeServer()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(64)
    fake.port = int(sock.getsockname()[1])

    config = uvicorn.Config(app=fake.app, log_level="critical", access_log=False)
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        for _ in range(200):
            if server.started:
                break
            if task.done():
                raise RuntimeError("假 Forge MCP 服务未能启动")
            await asyncio.sleep(0.01)
        assert server.started, "假 Forge MCP 服务启动超时"
        yield fake
    finally:
        server.should_exit = True
        with suppress(asyncio.TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=3.0)
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        sock.close()


# ---------------------------------------------------------------------------
# 0. T-056 配置默认值与联动校验
# ---------------------------------------------------------------------------


def test_t056_forge_default_url_and_auto_convert_settings_validation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证默认 Forge 前缀升级为 /artisan-engine/forge 及自动转换 3 键默认值与联动约束。"""
    for key in (
        "WISP_MCP_CONCH_ENABLED",
        "WISP_MCP_CONCH_BASE_URL",
        "WISP_MCP_CONCH_FILES_BASE_URL",
        "WISP_ARTIFACT_AUTO_CONVERT_ENABLED",
        "WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS",
        "WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE",
    ):
        monkeypatch.delenv(key, raising=False)

    assert DEFAULT_MCP_CONCH_BASE_URL == "http://127.0.0.1:11100/artisan-engine/forge"

    empty_env = tmp_path / "empty_t056.env"
    empty_env.write_text("", encoding="utf-8")
    defaults = load_mcp_conch_settings(empty_env)
    assert defaults.base_url == DEFAULT_MCP_CONCH_BASE_URL
    assert defaults.resolved_files_base_url == f"{DEFAULT_MCP_CONCH_BASE_URL}/files"
    assert defaults.artifact_auto_convert_enabled is False
    assert defaults.artifact_convert_sync_wait_seconds == 15.0
    assert defaults.artifact_convert_allow_sensitive is False

    # 开启自动转换但关闭 MCP_CONCH_ENABLED 必须报错拒绝
    with pytest.raises(ValidationError):
        McpConchSettings(enabled=False, artifact_auto_convert_enabled=True)

    # 非法等待窗必须报错拒绝
    for bad_wait in (0.0, -1.0, 300.1, float("nan"), float("inf")):
        with pytest.raises(ValidationError):
            McpConchSettings(
                enabled=True,
                artifact_auto_convert_enabled=True,
                artifact_convert_sync_wait_seconds=bad_wait,
            )


# ---------------------------------------------------------------------------
# 1. 迁移 010 两次幂等 + 四方 16 表结构与索引序逐字一致
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_migration_010_idempotent_and_four_way_16_table_parity(
    isolated_mysql: MySQLResource,
) -> None:
    """使用 isolated_mysql 及同实例临时库核验 010 连跑 2 次幂等保数据且四方 16 表 SHOW CREATE TABLE 逐字一致。"""
    raw = load_raw_env()
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password, "缺少 MYSQL_ROOT_PASSWORD"

    init_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "init"
    mig_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations"
    sql_001 = (init_dir / "001-agent-core-schema.sql").read_text(encoding="utf-8")
    sql_002 = (init_dir / "002-wisp-schema.sql").read_text(encoding="utf-8")
    mig_010 = (mig_dir / "010-artifact-rendered-pdf.sql").read_text(encoding="utf-8")
    pre_010_002 = _build_pre_010_schema_sql(sql_002)

    suffix = uuid.uuid4().hex[:8]
    db_doc = isolated_mysql.settings.database  # 已由 schema_sql("mysql") + wisp-mysql-schema.md 建表
    db_init = f"wisp_test_m010_init_{suffix}"
    db_mpy = f"wisp_test_m010_mpy_{suffix}"
    db_mig = f"wisp_test_m010_mig_{suffix}"
    extra_dbs = (db_init, db_mpy, db_mig)

    aid_priv = str(uuid.uuid4())
    aid_share = str(uuid.uuid4())
    aid_wd = str(uuid.uuid4())
    existing_rows = [
        (
            aid_priv,
            "emp-m010",
            f"file:///data/artifacts/emp-m010/{aid_priv}.docx",
            "spec.docx",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            4096,
            "1" * 64,
            "unclassified",
            "private",
            None,
        ),
        (
            aid_share,
            "emp-m010",
            f"file:///data/artifacts/emp-m010/{aid_share}.md",
            "readme.md",
            "text/markdown",
            512,
            "2" * 64,
            "unclassified",
            "shareable",
            None,
        ),
        (
            aid_wd,
            "emp-m010",
            f"file:///data/artifacts/emp-m010/{aid_wd}.pdf",
            "old.pdf",
            "application/pdf",
            2048,
            "3" * 64,
            "sensitive",
            "private",
            "2026-12-20 09:00:00.000000",
        ),
    ]

    conn = await asyncmy.connect(
        host=isolated_mysql.settings.host,
        port=isolated_mysql.settings.port,
        user="root",
        password=root_password,
        connect_timeout=5,
        autocommit=True,
    )
    created_dbs: list[str] = []
    try:
        async with conn.cursor() as cur:
            for db_name in extra_dbs:
                await cur.execute(
                    f"CREATE DATABASE `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
                )
                created_dbs.append(db_name)

            # 1) 001 + 002 空卷基线
            await cur.execute(f"USE `{db_init}`")
            for stmt in _split_sql_file_statements(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql_file_statements(sql_002):
                await cur.execute(stmt)

            # 2) app/infrastructure/mysql.py 基线
            await cur.execute(f"USE `{db_mpy}`")
            for stmt in get_all_baseline_ddl_statements():
                await cur.execute(stmt)

            # 3) 预 010 旧结构 + 已有数据 -> 连续执行 010 两次验证幂等且不丢数据
            await cur.execute(f"USE `{db_mig}`")
            for stmt in _split_sql_file_statements(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql_file_statements(pre_010_002):
                await cur.execute(stmt)

            for row in existing_rows:
                await cur.execute(
                    "INSERT INTO wisp_artifacts "
                    "(artifact_id, employee_id, storage_uri, filename, mime_type, size_bytes, sha256, "
                    "sensitivity_level, visibility, withdrawn_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    row,
                )

            # 第 1 次执行 010
            for stmt in _split_sql_file_statements(mig_010):
                await cur.execute(stmt)

            expected_10_cols = [
                "render_status",
                "rendered_storage_uri",
                "rendered_mime_type",
                "rendered_size_bytes",
                "rendered_sha256",
                "rendered_page_count",
                "render_workflow_id",
                "render_gap_id",
                "render_error_code",
                "rendered_at",
            ]
            await cur.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_artifacts' "
                "ORDER BY ORDINAL_POSITION",
                (db_mig,),
            )
            col_order = [r[0] for r in await cur.fetchall()]
            vis_idx = col_order.index("visibility")
            wd_idx = col_order.index("withdrawn_at")
            assert col_order[vis_idx + 1 : wd_idx] == expected_10_cols

            # 存量数据完好且默认 render_status='skipped'
            await cur.execute(
                "SELECT artifact_id, filename, visibility, render_status, rendered_storage_uri, "
                "rendered_page_count, withdrawn_at FROM wisp_artifacts"
            )
            after_run1 = {r[0]: r for r in await cur.fetchall()}
            assert len(after_run1) == 3
            for row in existing_rows:
                aid = row[0]
                assert after_run1[aid][1] == row[3]
                assert after_run1[aid][2] == row[8]
                assert after_run1[aid][3] == "skipped"
                assert after_run1[aid][4] is None
                assert after_run1[aid][5] is None

            # 在第 2 次重跑前写入一条已渲染记录，确认重跑幂等绝不覆盖既有渲染字段
            await cur.execute(
                "UPDATE wisp_artifacts "
                "SET render_status = 'ready', rendered_storage_uri = %s, rendered_mime_type = 'application/pdf', "
                "rendered_size_bytes = 9876, rendered_sha256 = %s, rendered_page_count = 3, "
                "render_workflow_id = 'wf-keep-1', rendered_at = '2026-12-29 08:00:00.000000' "
                "WHERE artifact_id = %s",
                (f"file:///data/artifacts_rendered/emp-m010/{aid_priv}.pdf", "a" * 64, aid_priv),
            )

            # 第 2 次执行 010（幂等无报错）
            for stmt in _split_sql_file_statements(mig_010):
                await cur.execute(stmt)

            await cur.execute(
                "SELECT artifact_id, filename, render_status, rendered_size_bytes, rendered_page_count, "
                "render_workflow_id FROM wisp_artifacts"
            )
            after_run2 = {r[0]: r for r in await cur.fetchall()}
            assert len(after_run2) == 3
            assert after_run2[aid_priv][2] == "ready"
            assert int(after_run2[aid_priv][3]) == 9876
            assert int(after_run2[aid_priv][4]) == 3
            assert after_run2[aid_priv][5] == "wf-keep-1"
            assert after_run2[aid_share][2] == "skipped"
            assert after_run2[aid_wd][2] == "skipped"

            # 四方 16 表 SHOW CREATE TABLE 逐字一致（含列定义、列序、字符集与索引序）
            snapshots: dict[str, dict[str, str]] = {}
            for label, db_name in (
                ("init_001_002", db_init),
                ("schema_sql_doc", db_doc),
                ("mysql_py_baseline", db_mpy),
                ("pre010_plus_010x2", db_mig),
            ):
                await cur.execute(f"SHOW TABLES FROM `{db_name}`")
                tables = sorted(r[0] for r in await cur.fetchall())
                assert len(tables) == 16, f"{label} 表数量异常：{len(tables)}"
                assert set(tables) == EXPECTED_ALL_TABLES
                ddl_map: dict[str, str] = {}
                for tbl in tables:
                    await cur.execute(f"SHOW CREATE TABLE `{db_name}`.`{tbl}`")
                    ddl_map[tbl] = (await cur.fetchone())[1]
                snapshots[label] = ddl_map

            baseline = snapshots["init_001_002"]
            for label in ("schema_sql_doc", "mysql_py_baseline", "pre010_plus_010x2"):
                assert set(snapshots[label].keys()) == set(baseline.keys())
                for tbl, expected_ddl in baseline.items():
                    assert snapshots[label][tbl] == expected_ddl, (
                        f"{label} 表 {tbl} SHOW CREATE TABLE 与 001+002 不一致"
                    )
    finally:
        try:
            if created_dbs:
                async with conn.cursor() as cur:
                    for db_name in created_dbs:
                        await cur.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# 2. 上传自动转标准 PDF（MD/DOCX/HEIC）+ 原件主权 100% 恒保 + 多页视觉阅读与缓存命中
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_upload_auto_convert_md_docx_heic_original_sovereignty_and_show_artifact(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """上传 Markdown/DOCX/HEIC 经假 Forge(/artisan-engine/forge) 转 3 页 PDF，校验双轨落盘、SSE/JSON 响应、下载逐字节原件与 show_artifact。"""
    pdf_bytes = _make_multipage_pdf()
    pdf_sha256 = hashlib.sha256(pdf_bytes).hexdigest()

    async with _run_fake_forge_server() as fake:
        call_counter = 0

        async def _conch_convert_handler(body: dict[str, Any], headers: dict[str, str]) -> Response:
            nonlocal call_counter
            call_counter += 1
            assert headers.get("mcp-session-id")
            assert headers.get("mcp-protocol-version") == MCP_PROTOCOL_VERSION
            args = (body.get("params") or {}).get("arguments") or {}
            assert args.get("caller_app") == "wisp-ingest"
            req_id = str(args.get("request_id") or "")
            assert req_id.startswith("wisp-ingest-")
            file_ids = args.get("file_ids") or []
            assert len(file_ids) == 1 and file_ids[0] in fake.staged_files

            out_id = f"out-pdf-{call_counter}"
            fake.output_files[out_id] = ("converted.pdf", pdf_bytes, "application/pdf")
            result_obj = _structured_call_result(
                {
                    "status": "completed",
                    "workflow_id": f"wf-conv-{call_counter}",
                    "capability": "doc_convert",
                    "result": "已转换为 3 页标准 PDF。",
                    "output_files": [
                        {
                            "file_id": out_id,
                            "filename": "converted.pdf",
                            "mime_type": "application/pdf",
                            "size_bytes": len(pdf_bytes),
                            "download_path": f"{_FORGE_PREFIX}/files/{out_id}",
                            "kind": "converted_pdf",
                        }
                    ],
                }
            )
            # 同时覆盖 Streamable HTTP SSE（前两次）与 JSON（第三次）两种响应形态
            if call_counter <= 2:
                token = ((body.get("params") or {}).get("_meta") or {}).get("progressToken")
                assert isinstance(token, str) and token

                async def _sse_gen() -> AsyncIterator[bytes]:
                    yield _sse_jsonrpc_frame(
                        {
                            "jsonrpc": "2.0",
                            "method": "notifications/progress",
                            "params": {
                                "progressToken": token,
                                "progress": 1,
                                "total": 2,
                                "message": "正在转换标准 PDF",
                            },
                        }
                    )
                    yield _sse_jsonrpc_frame(
                        {"jsonrpc": "2.0", "id": body["id"], "result": result_obj}
                    )

                return StreamingResponse(_sse_gen(), media_type="text/event-stream")
            return JSONResponse(
                content={"jsonrpc": "2.0", "id": body["id"], "result": result_obj}
            )

        fake.conch_handler = _conch_convert_handler

        emp_repo = EmployeeRepository(isolated_mysql)
        alice = await emp_repo.create(
            employee_id="emp-t56-alice",
            display_name="林清源",
            department="架构部",
            title="AI工程师",
            auth_subject="sub-t56-alice",
            wisp_tree_id="tree-t56-alice",
        )
        sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
        alice_token, *_ = await sessions.create(
            employee_id=alice.employee_id,
            auth_subject=alice.auth_subject,
            provider="web_pin",
        )
        alice_headers = {"Authorization": f"Bearer {alice_token}"}

        mcp_settings = McpConchSettings(
            enabled=True,
            base_url=fake.base_url,
            artifact_auto_convert_enabled=True,
            artifact_convert_sync_wait_seconds=10.0,
            artifact_convert_allow_sensitive=False,
        )
        chat = FakeChatProvider()
        app = create_app(
            settings=_make_settings(
                isolated_mysql,
                tmp_path,
                redis=isolated_redis,
                mcp_conch=mcp_settings,
            ),
            manage_db_lifespan=True,
            chat_provider=chat,
            hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        )

        samples = [
            (
                "architecture_notes.md",
                "# 架构方案说明\n\n第一行正文与图表说明。\n".encode("utf-8"),
                "text/markdown",
                ".md",
            ),
            (
                "quarterly_plan.docx",
                b"PK\x03\x04\x14\x00\x00\x00fake-docx-binary-payload-0123456789",
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                ".docx",
            ),
            (
                "whiteboard_photo.heic",
                b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heicfake-heic-payload",
                "image/heic",
                ".heic",
            ),
        ]

        async with app.router.lifespan_context(app):
            data_dir: Path = app.state.settings.app.data_dir
            uploaded_ids: dict[str, str] = {}

            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                for idx, (filename, raw_bytes, mime_type, ext) in enumerate(samples):
                    resp = await client.post(
                        f"{_API}/artifacts/upload",
                        headers=alice_headers,
                        files={"file": (filename, raw_bytes, mime_type)},
                    )
                    assert resp.status_code == 201, resp.text
                    body = resp.json()
                    art = body["artifact"]
                    aid = art["artifact_id"]
                    uploaded_ids[ext] = aid

                    assert art["filename"] == filename
                    assert art["render_status"] == "ready"
                    assert art["rendered_page_count"] == 3
                    assert art["rendered_mime_type"] == "application/pdf"
                    assert art["rendered_size_bytes"] == len(pdf_bytes)
                    assert art["rendered_sha256"] == pdf_sha256
                    assert art["rendered_at"] is not None
                    assert "rendered_storage_uri" not in art
                    assert "render_workflow_id" not in art
                    assert "已转标准 PDF（共 3 页，可用 view_artifact_pdf 逐页查看）" in body["supplemental_entry"]

                    # 双轨物理落盘核验：原件完整无篡改，渲染 PDF 落 artifacts_rendered/
                    orig_path = data_dir / "artifacts" / alice.employee_id / f"{aid}{ext}"
                    rendered_path = data_dir / "artifacts_rendered" / alice.employee_id / f"{aid}.pdf"
                    assert orig_path.is_file()
                    assert orig_path.read_bytes() == raw_bytes
                    assert rendered_path.is_file()
                    assert rendered_path.read_bytes() == pdf_bytes

                    # 假 Forge 收到的工具入参及输入暂存清理核验
                    recorded_call = fake.tool_calls[idx]
                    assert recorded_call["tool_name"] == "artisan_conch"
                    call_args = recorded_call["body"]["params"]["arguments"]
                    staged_id = fake.uploads[idx]["file_id"]
                    assert call_args["caller_app"] == "wisp-ingest"
                    assert call_args["request_id"] == f"wisp-ingest-{aid}"
                    assert call_args["file_ids"] == [staged_id]
                    assert fake.uploads[idx]["content_bytes"] == raw_bytes
                    assert staged_id in fake.deleted_files

                    # GET /artifacts/{id}/download 100% 返回逐字节原始原件，绝非转换 PDF
                    dl = await client.get(
                        f"{_API}/artifacts/{aid}/download",
                        headers=alice_headers,
                    )
                    assert dl.status_code == 200
                    assert dl.content == raw_bytes
                    assert dl.content != pdf_bytes
                    assert filename in dl.headers.get("content-disposition", "")

                # inspect_artifact 协同：Markdown 保留精确字符读取；DOCX 引导改用 view_artifact_pdf
                md_chunk = await app.state.artifact_service.inspect_artifact(
                    alice.employee_id,
                    artifact_id=uploaded_ids[".md"],
                )
                assert "第一行正文与图表说明" in md_chunk.content_excerpt
                docx_chunk = await app.state.artifact_service.inspect_artifact(
                    alice.employee_id,
                    artifact_id=uploaded_ids[".docx"],
                )
                assert f'view_artifact_pdf(file_id="{uploaded_ids[".docx"]}")' in docx_chunk.content_excerpt

            # 验证 WispFinishTaskTool show_artifact 富化仍指向原件文件名、类型与下载/预览链接
            docx_aid = uploaded_ids[".docx"]
            chat.enqueue(
                make_tool_call_completion(
                    "finish_task",
                    {
                        "content": "这是原始季度计划文档，请查收。",
                        "ui_action": {"type": "show_artifact", "artifact_id": docx_aid},
                    },
                )
            )
            hub: ClientEventHub = app.state.client_event_hub
            agent_mgr: WispAgentManager = app.state.agent_manager
            surfaces: list[dict[str, Any]] = []
            async with hub.subscribe(alice.employee_id) as sub:
                task = await agent_mgr.submit_user_message(alice, message="把季度计划原件发给我")
                await task.result()
                while not sub.queue.empty():
                    evt = sub.queue.get_nowait()
                    if evt is not None and evt[0] == "ui.surface":
                        surfaces.append(evt[1])

            assert len(surfaces) == 1
            surface_payload = surfaces[0]["payload"]
            assert surfaces[0]["kind"] == "show_artifact"
            assert surface_payload["artifact_id"] == docx_aid
            assert surface_payload["filename"] == "quarterly_plan.docx"
            assert (
                surface_payload["mime_type"]
                == "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            )
            assert surface_payload["size_bytes"] == len(samples[1][1])
            assert surface_payload["download_url"] == f"{_API}/artifacts/{docx_aid}/download"
            assert surface_payload["preview_url"] == f"{_API}/artifacts/{docx_aid}/download?disposition=inline"


@pytest.mark.asyncio
async def test_real_multipage_pdf_viewer_paging_folding_and_cache_pool_hit(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """经真实 AgentRuntime + PDFViewer 验证 3 页真 PDF 逐页翻页、末页提示、指定页重看、旧页折叠与 CachePool 命中（不重复读盘）。"""
    pdf_bytes = _make_multipage_pdf()
    chat = FakeChatProvider()
    env = _build_manager_env(
        isolated_mysql,
        tmp_path,
        mcp_conch=McpConchSettings(enabled=False),
        chat=chat,
    )
    manager: WispAgentManager = env["manager"]
    art_svc: ArtifactService = env["art_svc"]
    art_repo: ArtifactRepository = env["art_repo"]

    try:
        alice = await env["emp_repo"].create(
            employee_id="emp-pdf-paging",
            display_name="视觉阅读员",
            auth_subject="sub-pdf-paging",
            wisp_tree_id="tree-pdf-paging",
        )
        uploaded = await art_svc.upload_artifact(
            alice.employee_id,
            filename="design_deck.docx",
            content_bytes=b"PK\x03\x04fake-deck-bytes",
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            visibility="private",
        )
        aid = uploaded.artifact.artifact_id
        await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=alice.employee_id,
            artifact_id=aid,
            pdf_bytes=pdf_bytes,
            page_count=3,
        )

        # 统计底层磁盘读取次数：CachePool 生效时整轮 5 次查看仅首次读盘（load_count == 1）
        load_calls = 0
        orig_get_pdf = art_svc.get_accessible_rendered_pdf_bytes

        async def _counted_get_pdf(reader_employee_id: str, *, artifact_id: str):
            nonlocal load_calls
            load_calls += 1
            return await orig_get_pdf(reader_employee_id, artifact_id=artifact_id)

        art_svc.get_accessible_rendered_pdf_bytes = _counted_get_pdf  # type: ignore[method-assign]

        captured_page_images: dict[str, str] = {}
        observed_fold_state: dict[str, Any] = {}

        def _step_open_p1(_msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            return make_tool_call_completion("view_artifact_pdf", {"file_id": aid}, call_id="call_p1")

        def _step_open_p2(msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            imgs = _extract_image_urls(msgs)
            assert len(imgs) == 1 and imgs[0].startswith("data:image/png;base64,")
            captured_page_images["p1"] = imgs[0]
            tool_msgs = _find_tool_messages(msgs, "view_artifact_pdf")
            assert len(tool_msgs) == 1
            assert "第 1 / 3 页" in str(tool_msgs[0]["content"])
            assert "本页图像见随后提供的资料" in str(tool_msgs[0]["content"])
            # 省略 page_number 自动翻到第 2 页
            return make_tool_call_completion("view_artifact_pdf", {"file_id": aid}, call_id="call_p2")

        def _step_open_p3(msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            imgs = _extract_image_urls(msgs)
            assert len(imgs) == 2
            captured_page_images["p2"] = imgs[-1]
            assert captured_page_images["p2"] != captured_page_images["p1"]
            tool_msgs = _find_tool_messages(msgs, "view_artifact_pdf")
            assert "第 2 / 3 页" in str(tool_msgs[-1]["content"])
            # 省略 page_number 自动翻到第 3 页
            return make_tool_call_completion("view_artifact_pdf", {"file_id": aid}, call_id="call_p3")

        def _step_check_last_page_and_eof(msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            imgs = _extract_image_urls(msgs)
            assert len(imgs) == 3
            captured_page_images["p3"] = imgs[-1]
            assert captured_page_images["p3"] not in {captured_page_images["p1"], captured_page_images["p2"]}
            tool_msgs = _find_tool_messages(msgs, "view_artifact_pdf")
            p3_receipt = str(tool_msgs[-1]["content"])
            assert "第 3 / 3 页" in p3_receipt
            assert "已到末页" in p3_receipt
            # 再次省略 page_number 验证末页不循环且返回明确末页提示
            return make_tool_call_completion("view_artifact_pdf", {"file_id": aid}, call_id="call_eof")

        def _step_reopen_p1(msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            tool_msgs = _find_tool_messages(msgs, "view_artifact_pdf")
            eof_receipt = str(tool_msgs[-1]["content"])
            assert "最后一页" in eof_receipt
            # 指定 page_number=1 重看第 1 页
            return make_tool_call_completion(
                "view_artifact_pdf",
                {"file_id": aid, "page_number": 1},
                call_id="call_reopen_p1",
            )

        def _step_trigger_fold_round(msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            imgs = _extract_image_urls(msgs)
            captured_page_images["reopen_p1"] = imgs[-1]
            # 指定页重看第 1 页与首次第 1 页图像完全一致
            assert captured_page_images["reopen_p1"] == captured_page_images["p1"]
            # 执行一次轻量工作区记录，推动 PageDisplayWindow 超过 5 轮阈值，使最初 call_p1 折叠
            return make_tool_call_completion(
                "workspace_add",
                {"content": "已核对第 1~3 页关键结论"},
                call_id="call_ws_note",
            )

        def _step_verify_folded_and_finish(msgs: list[dict[str, Any]], _tools: Any, _idx: int):
            by_call = {
                str(m.get("tool_call_id") or ""): str(m.get("content") or "")
                for m in msgs
                if m.get("role") == "tool"
            }
            observed_fold_state["call_p1_receipt"] = by_call.get("call_p1", "")
            observed_fold_state["call_reopen_p1_receipt"] = by_call.get("call_reopen_p1", "")
            observed_fold_state["image_count"] = len(_extract_image_urls(msgs))
            return make_finish_completion("已完成全部 3 页视觉审阅与第 1 页复核。")

        chat.enqueue(
            _step_open_p1,
            _step_open_p2,
            _step_open_p3,
            _step_check_last_page_and_eof,
            _step_reopen_p1,
            _step_trigger_fold_round,
            _step_verify_folded_and_finish,
        )

        task = await manager.submit_user_message(alice, message="逐页审阅设计文档并复核第一页")
        res = await task.result()
        assert "已完成全部 3 页视觉审阅与第 1 页复核。" in (res.answer or "")

        # 确认第 1 页旧回执已被 FoldableToolContent 自动折叠，最新重看页仍展开展示
        assert "本页图像当前未展示" in observed_fold_state["call_p1_receipt"]
        assert "本页图像见随后提供的资料" in observed_fold_state["call_reopen_p1_receipt"]
        # call_p1 已折叠不再附加图片，此时仅剩 call_p2/call_p3/call_reopen_p1 共 3 张图
        assert observed_fold_state["image_count"] == 3
        # 5 次查看（4 次成功 + 1 次越界）全部命中同一 CachePool，仅首次读盘 1 次！
        assert load_calls == 1, f"预期 CachePool 命中仅读盘 1 次，实际 {load_calls} 次"
    finally:
        await manager.close()


# ---------------------------------------------------------------------------
# 3. view_artifact_pdf 实时权限撤回与删除防泄露（含缓存、旧页回读与进度条文件名）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pdf_viewer_realtime_revocation_deletion_and_progress_filename_anti_leak(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证未共享拒绝、撤回共享与物理删除后：进度条零文件名泄露、缓存命中拒访、旧 ToolPageReference 回读抛 ToolPageUnavailable。"""
    pdf_bytes = _make_multipage_pdf()
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-perm-alice",
        display_name="权限甲",
        auth_subject="sub-perm-alice",
        wisp_tree_id="tree-perm-alice",
    )
    bob = await emp_repo.create(
        employee_id="emp-perm-bob",
        display_name="权限乙",
        auth_subject="sub-perm-bob",
        wisp_tree_id="tree-perm-bob",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id,
        auth_subject=alice.auth_subject,
        provider="web_pin",
    )
    alice_headers = {"Authorization": f"Bearer {alice_token}"}

    chat = FakeChatProvider()
    app = create_app(
        settings=_make_settings(
            isolated_mysql,
            tmp_path,
            redis=isolated_redis,
            mcp_conch=McpConchSettings(enabled=False),
        ),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )

    async with app.router.lifespan_context(app):
        art_svc: ArtifactService = app.state.artifact_service
        art_repo: ArtifactRepository = app.state.artifact_repo

        # 0) 同事未共享 private 原件从一开始即拒绝，且进度条零文件名泄露
        priv_art = (
            await art_svc.upload_artifact(
                alice.employee_id,
                filename="top_secret_compensation_2026.docx",
                content_bytes=b"PK\x03\x04priv-docx",
                mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                visibility="private",
            )
        ).artifact
        await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=alice.employee_id,
            artifact_id=priv_art.artifact_id,
            pdf_bytes=pdf_bytes,
        )

        # 1) 场景 A 原件（shareable -> private）与场景 B 原件（shareable -> DELETE）
        shared_a = (
            await art_svc.upload_artifact(
                alice.employee_id,
                filename="board_strategy_q4_secret.docx",
                content_bytes=b"PK\x03\x04shared-a",
                mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                visibility="shareable",
            )
        ).artifact
        await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=alice.employee_id,
            artifact_id=shared_a.artifact_id,
            pdf_bytes=pdf_bytes,
        )

        shared_b = (
            await art_svc.upload_artifact(
                alice.employee_id,
                filename="merger_roadmap_2027_confidential.docx",
                content_bytes=b"PK\x03\x04shared-b",
                mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                visibility="shareable",
            )
        ).artifact
        await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=alice.employee_id,
            artifact_id=shared_b.artifact_id,
            pdf_bytes=pdf_bytes,
        )

        viewer_bob, tool_bob = build_artifact_pdf_viewer_and_tool(
            owner_employee_id=bob.employee_id,
            artifact_service=art_svc,
        )
        session_cache = CacheScope("session")
        try:
            # --- 校验 0：同事 private 原件一开始即被拒绝、进度零泄露 ---
            assert tool_bob.progress_factory is not None
            prog_priv = await tool_bob.progress_factory(ViewPDFArguments(file_id=priv_art.artifact_id))
            assert prog_priv.message == "正在查看 PDF 文件"
            assert "top_secret_compensation_2026" not in prog_priv.message

            ex_priv = await _execute_pdf_tool_in_scope(
                tool_bob,
                session_cache,
                file_id=priv_art.artifact_id,
            )
            assert ex_priv.result.status == "failed"
            assert ex_priv.result.tool_result["code"] == "file_unavailable"
            assert "top_secret_compensation_2026" not in json.dumps(
                ex_priv.result.tool_result, ensure_ascii=False
            )

            # --- 场景 A：Bob 首次查看入缓存并获 ToolPageReference -> Alice 切 private ---
            prog_a_before = await tool_bob.progress_factory(ViewPDFArguments(file_id=shared_a.artifact_id))
            assert prog_a_before.message == "正在查看 PDF 文件：board_strategy_q4_secret.docx"

            ex_a1 = await _execute_pdf_tool_in_scope(
                tool_bob,
                session_cache,
                file_id=shared_a.artifact_id,
            )
            assert ex_a1.result.status == "succeeded"
            assert ex_a1.result.tool_result["page_number"] == 1
            ref_a: ToolPageReference = ex_a1.result.content.pages[0]
            # 确认文档确已进入 Bob 的 CachePool 且撤回前 page_resolver 可正常解析
            assert shared_a.artifact_id in session_cache.store_for(viewer_bob.pool)
            assert tool_bob.page_resolver is not None
            resolved_before = await tool_bob.page_resolver(ref_a)
            assert resolved_before[0]["image_url"]["url"].startswith("data:image/png;base64,")

            # Alice 将 shared_a 由 shareable 切换为 private
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                patch_resp = await client.patch(
                    f"{_API}/artifacts/{shared_a.artifact_id}/visibility",
                    headers=alice_headers,
                    json={"visibility": "private"},
                )
                assert patch_resp.status_code == 200
                assert patch_resp.json()["visibility"] == "private"

            # 即使 shared_a 仍在 CachePool 中，三道防线必须同时拦截且零文件名泄露
            assert shared_a.artifact_id in session_cache.store_for(viewer_bob.pool)
            prog_a_after = await tool_bob.progress_factory(ViewPDFArguments(file_id=shared_a.artifact_id))
            assert prog_a_after.message == "正在查看 PDF 文件"
            assert "board_strategy_q4_secret" not in prog_a_after.message

            ex_a_revoked = await _execute_pdf_tool_in_scope(
                tool_bob,
                session_cache,
                file_id=shared_a.artifact_id,
            )
            assert ex_a_revoked.result.status == "failed"
            assert ex_a_revoked.result.tool_result["code"] == "file_unavailable"
            assert "board_strategy_q4_secret" not in str(ex_a_revoked.result.content.text or "")

            with pytest.raises(ToolPageUnavailable):
                await tool_bob.page_resolver(ref_a)
            with pytest.raises(ToolPageUnavailable):
                await viewer_bob.resolve_page(ref_a)

            # --- 场景 B：Bob 首次查看入缓存并获 ToolPageReference -> Alice DELETE /artifacts/{id} ---
            prog_b_before = await tool_bob.progress_factory(ViewPDFArguments(file_id=shared_b.artifact_id))
            assert prog_b_before.message == "正在查看 PDF 文件：merger_roadmap_2027_confidential.docx"

            ex_b1 = await _execute_pdf_tool_in_scope(
                tool_bob,
                session_cache,
                file_id=shared_b.artifact_id,
            )
            assert ex_b1.result.status == "succeeded"
            ref_b: ToolPageReference = ex_b1.result.content.pages[0]
            assert shared_b.artifact_id in session_cache.store_for(viewer_bob.pool)

            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                del_resp = await client.delete(
                    f"{_API}/artifacts/{shared_b.artifact_id}",
                    headers=alice_headers,
                )
                assert del_resp.status_code == 200
                assert del_resp.json()["deleted"] is True

            assert shared_b.artifact_id in session_cache.store_for(viewer_bob.pool)
            prog_b_after = await tool_bob.progress_factory(ViewPDFArguments(file_id=shared_b.artifact_id))
            assert prog_b_after.message == "正在查看 PDF 文件"
            assert "merger_roadmap_2027_confidential" not in prog_b_after.message

            ex_b_deleted = await _execute_pdf_tool_in_scope(
                tool_bob,
                session_cache,
                file_id=shared_b.artifact_id,
            )
            assert ex_b_deleted.result.status == "failed"
            assert ex_b_deleted.result.tool_result["code"] == "file_unavailable"
            assert "merger_roadmap_2027_confidential" not in str(ex_b_deleted.result.content.text or "")

            with pytest.raises(ToolPageUnavailable):
                await tool_bob.page_resolver(ref_b)
            with pytest.raises(ToolPageUnavailable):
                await viewer_bob.resolve_page(ref_b)
        finally:
            await viewer_bob.aclose()
            session_cache.close()

        # --- 附加端到端运行时验证：AgentRuntime 多轮中实时撤回共享，旧页立即不可回读且新进度条不泄文件名 ---
        live_art = (
            await art_svc.upload_artifact(
                alice.employee_id,
                filename="live_revoke_doc_99.docx",
                content_bytes=b"PK\x03\x04live-revoke",
                mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                visibility="shareable",
            )
        ).artifact
        await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=alice.employee_id,
            artifact_id=live_art.artifact_id,
            pdf_bytes=pdf_bytes,
        )

        # 在第 1 次查看完成后、第 2 次查看前撤回共享，验证运行中页面回读与进度条双双阻断
        revoke_done = asyncio.Event()
        observed_after_revoke: dict[str, Any] = {}

        def _live_step1(_m: list[dict[str, Any]], _t: Any, _i: int):
            return make_tool_call_completion(
                "view_artifact_pdf",
                {"file_id": live_art.artifact_id},
                call_id="live_p1",
            )

        def _live_step2(msgs: list[dict[str, Any]], _t: Any, _i: int):
            assert len(_extract_image_urls(msgs)) == 1
            # 安排在返回本步调用后、执行下步前立刻将原件切为 private（利用自定义包装）
            return make_tool_call_completion(
                "view_artifact_pdf",
                {"file_id": live_art.artifact_id, "page_number": 2},
                call_id="live_p2",
            )

        def _live_step3(msgs: list[dict[str, Any]], _t: Any, _i: int):
            observed_after_revoke["images"] = _extract_image_urls(msgs)
            by_call = {
                str(m.get("tool_call_id") or ""): str(m.get("content") or "")
                for m in msgs
                if m.get("role") == "tool"
            }
            observed_after_revoke["live_p1"] = by_call.get("live_p1", "")
            observed_after_revoke["live_p2"] = by_call.get("live_p2", "")
            return make_finish_completion("该文件目前已无访问权限。")

        orig_create = chat.create_chat_completion

        async def _revoking_create(*args: Any, **kwargs: Any):
            res = await orig_create(*args, **kwargs)
            if len(chat.calls) == 2 and not revoke_done.is_set():
                await art_svc.update_visibility(
                    alice.employee_id,
                    artifact_id=live_art.artifact_id,
                    visibility="private",
                )
                revoke_done.set()
            return res

        chat.create_chat_completion = _revoking_create  # type: ignore[method-assign]
        chat.enqueue(_live_step1, _live_step2, _live_step3)

        bob_token, *_ = await sessions.create(
            employee_id=bob.employee_id,
            auth_subject=bob.auth_subject,
            provider="web_pin",
        )
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            sse_resp = await client.post(
                f"{_API}/chat/stream",
                headers={"Authorization": f"Bearer {bob_token}"},
                json={"message": "帮我看下共享文件两页内容"},
            )
            assert sse_resp.status_code == 200
            sse_events = _parse_sse_events(sse_resp.text)

        progress_msgs = [
            str(data.get("message") or "")
            for evt, data in sse_events
            if evt == "progress"
        ]
        # 第 1 次查看（撤回前）带文件名；第 2 次查看（撤回后）仅发通用 "正在查看 PDF 文件"，文件名只出现 1 次
        assert progress_msgs.count("正在查看 PDF 文件：live_revoke_doc_99.docx") == 1
        assert "正在查看 PDF 文件" in progress_msgs
        # 第 3 轮模型上下文中：旧页 live_p1 图像已被阻断（零图片回放），显示不可读取；live_p2 无权访问
        assert observed_after_revoke["images"] == []
        assert "本页图像当前无法读取" in observed_after_revoke["live_p1"]
        assert "无权访问" in observed_after_revoke["live_p2"] or "不存在" in observed_after_revoke["live_p2"]


# ---------------------------------------------------------------------------
# 4. unsupported + gap_id、超时转后台接续、删除竞态零孤儿、级联删盘、sensitive 拦截、MCP 降级与原件 PDF 回退
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_upload_unsupported_gap_id_sensitive_skip_mcp_degradation_and_native_pdf_fallback(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 unsupported+gap_id、sensitive 默认跳过、MCP 不可达/500 降级 201 不丢文件，以及原件 PDF 在 skipped/failed 时回退可读。"""
    native_pdf_bytes = _make_multipage_pdf()
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-deg-alice",
        display_name="降级测试员",
        auth_subject="sub-deg-alice",
        wisp_tree_id="tree-deg-alice",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id,
        auth_subject=alice.auth_subject,
        provider="web_pin",
    )
    alice_headers = {"Authorization": f"Bearer {alice_token}"}

    # Part A: 假 Forge 返回 unsupported + gap_id="gap-conv-001"，敏感原件跳过，HTTP 500 降级
    async with _run_fake_forge_server() as fake:
        mode = "unsupported"

        async def _conch_handler(body: dict[str, Any], _headers: dict[str, str]) -> Response:
            if mode == "unsupported":
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "unsupported",
                                "workflow_id": "wf-unsup-001",
                                "gap_id": "gap-conv-001",
                                "message": "暂不支持 .dwg 工程图纸视觉转换",
                            }
                        ),
                    }
                )
            return JSONResponse(status_code=500, content={"error": "forge internal 500"})

        fake.conch_handler = _conch_handler
        mcp_settings = McpConchSettings(
            enabled=True,
            base_url=fake.base_url,
            artifact_auto_convert_enabled=True,
            artifact_convert_sync_wait_seconds=10.0,
            artifact_convert_allow_sensitive=False,
        )
        app = create_app(
            settings=_make_settings(
                isolated_mysql,
                tmp_path / "part_a",
                redis=isolated_redis,
                mcp_conch=mcp_settings,
            ),
            manage_db_lifespan=True,
            chat_provider=FakeChatProvider(),
            hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        )

        async with app.router.lifespan_context(app):
            art_svc: ArtifactService = app.state.artifact_service
            viewer, pdf_tool = build_artifact_pdf_viewer_and_tool(
                owner_employee_id=alice.employee_id,
                artifact_service=art_svc,
            )
            cache_scope = CacheScope("session")
            try:
                async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                    # 1) unsupported + gap_id="gap-conv-001"
                    cad_bytes = b"AC1027-fake-cad-drawing-bytes"
                    r_unsup = await client.post(
                        f"{_API}/artifacts/upload",
                        headers=alice_headers,
                        files={"file": ("floorplan.dwg", cad_bytes, "application/octet-stream")},
                    )
                    assert r_unsup.status_code == 201, r_unsup.text
                    u_body = r_unsup.json()
                    assert u_body["artifact"]["render_status"] == "unsupported"
                    assert u_body["artifact"]["render_gap_id"] == "gap-conv-001"
                    assert "暂不支持视觉转换" in u_body["supplemental_entry"]
                    assert len(fake.uploads) == 1
                    assert fake.deleted_files == [fake.uploads[0]["file_id"]]
                    dl_cad = await client.get(
                        f"{_API}/artifacts/{u_body['artifact']['artifact_id']}/download",
                        headers=alice_headers,
                    )
                    assert dl_cad.status_code == 200 and dl_cad.content == cad_bytes

                    # 2) sensitivity_level="sensitive" 默认不调 MCP，render_status="skipped"
                    fake.uploads.clear()
                    fake.tool_calls.clear()
                    r_sens = await client.post(
                        f"{_API}/artifacts/upload",
                        headers=alice_headers,
                        data={"sensitivity_level": "sensitive"},
                        files={"file": ("salary_policy.pdf", native_pdf_bytes, "application/pdf")},
                    )
                    assert r_sens.status_code == 201, r_sens.text
                    s_art = r_sens.json()["artifact"]
                    assert s_art["sensitivity_level"] == "sensitive"
                    assert s_art["render_status"] == "skipped"
                    assert fake.uploads == [] and fake.tool_calls == []

                    # 原始文件本身为有效 PDF 且 render_status="skipped" -> view_artifact_pdf 回退读取原件 PDF 成功！
                    ex_skip_pdf = await _execute_pdf_tool_in_scope(
                        pdf_tool,
                        cache_scope,
                        file_id=s_art["artifact_id"],
                    )
                    assert ex_skip_pdf.result.status == "succeeded"
                    assert ex_skip_pdf.result.tool_result["page_number"] == 1
                    assert ex_skip_pdf.result.tool_result["page_count"] == 3

                    # 3) MCP 返回 500 -> 上传仍返 201、render_status="failed"，原件完好可下载，且原件为 PDF 时回退可读
                    mode = "http_500"
                    r_500 = await client.post(
                        f"{_API}/artifacts/upload",
                        headers=alice_headers,
                        files={"file": ("contract_native.pdf", native_pdf_bytes, "application/pdf")},
                    )
                    assert r_500.status_code == 201, r_500.text
                    f500_art = r_500.json()["artifact"]
                    assert f500_art["render_status"] == "failed"
                    assert f500_art["render_error_code"]
                    dl_500 = await client.get(
                        f"{_API}/artifacts/{f500_art['artifact_id']}/download",
                        headers=alice_headers,
                    )
                    assert dl_500.status_code == 200 and dl_500.content == native_pdf_bytes

                    ex_fail_pdf = await _execute_pdf_tool_in_scope(
                        pdf_tool,
                        cache_scope,
                        file_id=f500_art["artifact_id"],
                    )
                    assert ex_fail_pdf.result.status == "succeeded"
                    assert ex_fail_pdf.result.tool_result["page_number"] == 1
                    assert ex_fail_pdf.result.tool_result["page_count"] == 3
            finally:
                await viewer.aclose()
                cache_scope.close()

    # Part B: MCP 端口彻底不可达（连接拒绝）-> 上传仍返回 201、render_status="failed"，原件完好可下载
    dead_url = f"http://127.0.0.1:{_closed_loopback_port()}{_FORGE_PREFIX}"
    app_dead = create_app(
        settings=_make_settings(
            isolated_mysql,
            tmp_path / "part_b",
            redis=isolated_redis,
            mcp_conch=McpConchSettings(
                enabled=True,
                base_url=dead_url,
                artifact_auto_convert_enabled=True,
                artifact_convert_sync_wait_seconds=5.0,
            ),
        ),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    async with app_dead.router.lifespan_context(app_dead):
        raw_docx = b"PK\x03\x04unreachable-mcp-still-saves-original"
        async with AsyncClient(transport=ASGITransport(app=app_dead), base_url="http://test") as client:
            r_dead = await client.post(
                f"{_API}/artifacts/upload",
                headers=alice_headers,
                files={
                    "file": (
                        "offline_resilient.docx",
                        raw_docx,
                        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                    )
                },
            )
            assert r_dead.status_code == 201, r_dead.text
            dead_art = r_dead.json()["artifact"]
            assert dead_art["render_status"] == "failed"
            assert dead_art["render_error_code"]
            dl_dead = await client.get(
                f"{_API}/artifacts/{dead_art['artifact_id']}/download",
                headers=alice_headers,
            )
            assert dl_dead.status_code == 200 and dl_dead.content == raw_docx


@pytest.mark.asyncio
async def test_upload_sync_timeout_and_in_progress_background_continuation_then_ready(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证短同步窗超时转后台 + in_progress(continuation_id) 后台续接：上传秒返 pending、不提前删暂存、view_artifact_pdf 返 render_pending，随后自动变 ready 可读。"""
    pdf_bytes = _make_multipage_pdf()
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-bg-alice",
        display_name="后台续接员",
        auth_subject="sub-bg-alice",
        wisp_tree_id="tree-bg-alice",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id,
        auth_subject=alice.auth_subject,
        provider="web_pin",
    )
    alice_headers = {"Authorization": f"Bearer {alice_token}"}

    async with _run_fake_forge_server() as fake:
        slow_release = asyncio.Event()
        cont_release = asyncio.Event()
        scenario_mode = "slow_sync_timeout"

        async def _conch_handler(body: dict[str, Any], _headers: dict[str, str]) -> Response:
            args = (body.get("params") or {}).get("arguments") or {}
            assert args.get("caller_app") == "wisp-ingest"

            if scenario_mode == "slow_sync_timeout":
                await asyncio.wait_for(slow_release.wait(), timeout=10.0)
                out_id = "out-slow-pdf"
                fake.output_files[out_id] = ("slow.pdf", pdf_bytes, "application/pdf")
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "completed",
                                "workflow_id": "wf-slow-1",
                                "capability": "doc_convert",
                                "result": "慢转换已完成",
                                "output_files": [
                                    {
                                        "file_id": out_id,
                                        "filename": "slow.pdf",
                                        "mime_type": "application/pdf",
                                        "size_bytes": len(pdf_bytes),
                                        "download_path": f"{_FORGE_PREFIX}/files/{out_id}",
                                        "kind": "converted_pdf",
                                    }
                                ],
                            }
                        ),
                    }
                )

            # scenario_mode == "in_progress_continuation"
            cont_id = args.get("continuation_id")
            if not cont_id:
                assert len(args.get("file_ids") or []) == 1
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "in_progress",
                                "workflow_id": "wf-cont-1",
                                "continuation_id": "cont-t56-bg-01",
                                "message": "转换任务排队中",
                            }
                        ),
                    }
                )
            assert cont_id == "cont-t56-bg-01"
            assert args.get("file_ids") == []
            await asyncio.wait_for(cont_release.wait(), timeout=10.0)
            out_id = "out-cont-pdf"
            fake.output_files[out_id] = ("cont.pdf", pdf_bytes, "application/pdf")
            return JSONResponse(
                content={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": _structured_call_result(
                        {
                            "status": "completed",
                            "workflow_id": "wf-cont-1",
                            "capability": "doc_convert",
                            "result": "后台续接转换完成",
                            "output_files": [
                                {
                                    "file_id": out_id,
                                    "filename": "cont.pdf",
                                    "mime_type": "application/pdf",
                                    "size_bytes": len(pdf_bytes),
                                    "download_path": f"{_FORGE_PREFIX}/files/{out_id}",
                                    "kind": "converted_pdf",
                                }
                            ],
                        }
                    ),
                }
            )

        fake.conch_handler = _conch_handler
        mcp_settings = McpConchSettings(
            enabled=True,
            base_url=fake.base_url,
            artifact_auto_convert_enabled=True,
            artifact_convert_sync_wait_seconds=0.1,
        )
        app = create_app(
            settings=_make_settings(
                isolated_mysql,
                tmp_path,
                redis=isolated_redis,
                mcp_conch=mcp_settings,
            ),
            manage_db_lifespan=True,
            chat_provider=FakeChatProvider(),
            hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        )

        async with app.router.lifespan_context(app):
            render_svc: ArtifactRenderService = app.state.artifact_render_service
            render_svc._continuation_poll_interval_seconds = 0.02
            art_svc: ArtifactService = app.state.artifact_service
            viewer, pdf_tool = build_artifact_pdf_viewer_and_tool(
                owner_employee_id=alice.employee_id,
                artifact_service=art_svc,
            )
            cache_scope = CacheScope("session")
            try:
                async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                    # --- 路径 1：慢响应触发 0.1s 同步超时转后台 ---
                    t0 = time.monotonic()
                    r_slow = await client.post(
                        f"{_API}/artifacts/upload",
                        headers=alice_headers,
                        files={"file": ("slow_deck.pptx", b"PK\x03\x04slow-pptx", "application/octet-stream")},
                    )
                    elapsed = time.monotonic() - t0
                    assert r_slow.status_code == 201, r_slow.text
                    assert elapsed < 2.0, f"短同步窗未及时返回，耗时 {elapsed:.2f}s"
                    slow_aid = r_slow.json()["artifact"]["artifact_id"]
                    assert r_slow.json()["artifact"]["render_status"] == "pending"
                    assert fake.deleted_files == []  # 严禁提前删除输入 file_id

                    # pending 期间调用 view_artifact_pdf 返回 correctable(render_pending)
                    ex_pending_1 = await _execute_pdf_tool_in_scope(
                        pdf_tool,
                        cache_scope,
                        file_id=slow_aid,
                    )
                    assert ex_pending_1.result.status == "failed"
                    assert ex_pending_1.result.failure_mode == "correctable"
                    assert ex_pending_1.result.tool_result["code"] == "render_pending"

                    # 放行后台完成并等待收敛
                    slow_release.set()
                    await asyncio.wait_for(render_svc.wait_background_tasks(), timeout=5.0)

                    get_slow = await client.get(f"{_API}/artifacts/{slow_aid}", headers=alice_headers)
                    assert get_slow.status_code == 200
                    assert get_slow.json()["render_status"] == "ready"
                    assert get_slow.json()["rendered_page_count"] == 3
                    assert len(fake.deleted_files) == 1

                    # 变 ready 后 view_artifact_pdf 恢复正常可读
                    ex_ready_1 = await _execute_pdf_tool_in_scope(
                        pdf_tool,
                        cache_scope,
                        file_id=slow_aid,
                    )
                    assert ex_ready_1.result.status == "succeeded"
                    assert ex_ready_1.result.tool_result["page_number"] == 1
                    assert ex_ready_1.result.tool_result["page_count"] == 3

                    # --- 路径 2：Forge 立即返回 in_progress + continuation_id，后台续接完成后变 ready ---
                    scenario_mode = "in_progress_continuation"
                    fake.deleted_files.clear()
                    r_cont = await client.post(
                        f"{_API}/artifacts/upload",
                        headers=alice_headers,
                        files={"file": ("long_manual.docx", b"PK\x03\x04cont-docx", "application/octet-stream")},
                    )
                    assert r_cont.status_code == 201, r_cont.text
                    cont_aid = r_cont.json()["artifact"]["artifact_id"]
                    assert r_cont.json()["artifact"]["render_status"] == "pending"
                    assert fake.deleted_files == []  # in_progress 必须保留暂存 file_id

                    ex_pending_2 = await _execute_pdf_tool_in_scope(
                        pdf_tool,
                        cache_scope,
                        file_id=cont_aid,
                    )
                    assert ex_pending_2.result.status == "failed"
                    assert ex_pending_2.result.failure_mode == "correctable"
                    assert ex_pending_2.result.tool_result["code"] == "render_pending"

                    cont_release.set()
                    await asyncio.wait_for(render_svc.wait_background_tasks(), timeout=5.0)

                    get_cont = await client.get(f"{_API}/artifacts/{cont_aid}", headers=alice_headers)
                    assert get_cont.status_code == 200
                    assert get_cont.json()["render_status"] == "ready"
                    assert get_cont.json()["rendered_page_count"] == 3
                    assert len(fake.deleted_files) == 1

                    ex_ready_2 = await _execute_pdf_tool_in_scope(
                        pdf_tool,
                        cache_scope,
                        file_id=cont_aid,
                    )
                    assert ex_ready_2.result.status == "succeeded"
                    assert ex_ready_2.result.tool_result["page_number"] == 1
                    assert ex_ready_2.result.tool_result["page_count"] == 3
            finally:
                await viewer.aclose()
                cache_scope.close()


@pytest.mark.asyncio
async def test_delete_race_zero_orphans_and_cascade_disk_cleanup(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证并发删除竞态（在途取消 + DB withdrawn_at 落账竞态）零孤儿 PDF，及物理删除同步删净原件与渲染 PDF。"""
    pdf_bytes = _make_multipage_pdf()
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-race-alice",
        display_name="竞态测试员",
        auth_subject="sub-race-alice",
        wisp_tree_id="tree-race-alice",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id,
        auth_subject=alice.auth_subject,
        provider="web_pin",
    )
    alice_headers = {"Authorization": f"Bearer {alice_token}"}

    async with _run_fake_forge_server() as fake:
        forge_entered = asyncio.Event()
        forge_release = asyncio.Event()
        download_race_hook: list[Callable[[], Awaitable[None]]] = []
        mode = "in_flight_race"

        async def _conch_handler(body: dict[str, Any], _headers: dict[str, str]) -> Response:
            if mode == "in_flight_race":
                forge_entered.set()
                await asyncio.wait_for(forge_release.wait(), timeout=10.0)
                out_id = "out-race-1"
            elif mode == "db_commit_race":
                out_id = "out-race-2"
            else:
                out_id = "out-cascade-1"
            fake.output_files[out_id] = ("race.pdf", pdf_bytes, "application/pdf")
            return JSONResponse(
                content={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": _structured_call_result(
                        {
                            "status": "completed",
                            "workflow_id": f"wf-{out_id}",
                            "capability": "doc_convert",
                            "result": "完成",
                            "output_files": [
                                {
                                    "file_id": out_id,
                                    "filename": "race.pdf",
                                    "mime_type": "application/pdf",
                                    "size_bytes": len(pdf_bytes),
                                    "download_path": f"{_FORGE_PREFIX}/files/{out_id}",
                                    "kind": "converted_pdf",
                                }
                            ],
                        }
                    ),
                }
            )

        async def _race_download_handler() -> Response:
            # 在下载完成、写入渲染 PDF 并尝试 update_render_state 之前，直接写库置 withdrawn_at 触发 rowcount==0 竞态保护
            for hook in list(download_race_hook):
                await hook()
            download_race_hook.clear()
            return Response(
                content=pdf_bytes,
                media_type="application/pdf",
                headers={"Content-Disposition": 'attachment; filename="race.pdf"'},
            )

        fake.conch_handler = _conch_handler
        fake.download_handlers["out-race-2"] = _race_download_handler

        mcp_settings = McpConchSettings(
            enabled=True,
            base_url=fake.base_url,
            artifact_auto_convert_enabled=True,
            artifact_convert_sync_wait_seconds=0.1,
        )
        app = create_app(
            settings=_make_settings(
                isolated_mysql,
                tmp_path,
                redis=isolated_redis,
                mcp_conch=mcp_settings,
            ),
            manage_db_lifespan=True,
            chat_provider=FakeChatProvider(),
            hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        )

        async with app.router.lifespan_context(app):
            data_dir: Path = app.state.settings.app.data_dir
            rendered_root = data_dir / "artifacts_rendered"
            render_svc: ArtifactRenderService = app.state.artifact_render_service
            art_repo: ArtifactRepository = app.state.artifact_repo

            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                # --- 场景 1：上传秒返 pending -> 后台未完成前用户 DELETE /artifacts/{id} -> 零孤儿 PDF ---
                r1 = await client.post(
                    f"{_API}/artifacts/upload",
                    headers=alice_headers,
                    files={"file": ("race_inflight.docx", b"PK\x03\x04race1", "application/octet-stream")},
                )
                assert r1.status_code == 201 and r1.json()["artifact"]["render_status"] == "pending"
                aid1 = r1.json()["artifact"]["artifact_id"]
                await asyncio.wait_for(forge_entered.wait(), timeout=5.0)

                del1 = await client.delete(f"{_API}/artifacts/{aid1}", headers=alice_headers)
                assert del1.status_code == 200 and del1.json()["deleted"] is True

                forge_release.set()
                await asyncio.wait_for(render_svc.wait_background_tasks(), timeout=5.0)

                assert not (data_dir / "artifacts" / alice.employee_id / f"{aid1}.docx").exists()
                assert not list(rendered_root.rglob("*.pdf")) if rendered_root.exists() else True

                # --- 场景 2：DB withdrawn_at 落账竞态（绕过内存取消标记，检验 update_render_state rowcount==0 后删净刚落盘 PDF） ---
                mode = "db_commit_race"
                render_svc._mcp_settings = McpConchSettings(
                    enabled=True,
                    base_url=fake.base_url,
                    artifact_auto_convert_enabled=True,
                    artifact_convert_sync_wait_seconds=10.0,
                )
                race_target_holder: list[str] = []

                async def _mark_db_deleted_mid_download() -> None:
                    rows = await art_repo.list_for_owner(
                        owner_employee_id=alice.employee_id,
                        include_withdrawn=False,
                        limit=10,
                    )
                    assert len(rows) == 1
                    race_target_holder.append(rows[0].artifact_id)
                    await art_repo.mark_deleted(
                        owner_employee_id=alice.employee_id,
                        artifact_id=rows[0].artifact_id,
                    )

                download_race_hook.append(_mark_db_deleted_mid_download)
                r2 = await client.post(
                    f"{_API}/artifacts/upload",
                    headers=alice_headers,
                    files={"file": ("race_db.docx", b"PK\x03\x04race2", "application/octet-stream")},
                )
                assert r2.status_code == 201
                assert len(race_target_holder) == 1
                assert not list(rendered_root.rglob("*.pdf")) if rendered_root.exists() else True

                # --- 场景 3：正常 ready 原件物理 DELETE -> 同步删净 data/artifacts/ 与 data/artifacts_rendered/ ---
                mode = "cascade_ready"
                r3 = await client.post(
                    f"{_API}/artifacts/upload",
                    headers=alice_headers,
                    files={"file": ("annual_summary.docx", b"PK\x03\x04cascade", "application/octet-stream")},
                )
                assert r3.status_code == 201
                aid3 = r3.json()["artifact"]["artifact_id"]
                assert r3.json()["artifact"]["render_status"] == "ready"
                orig_file_3 = data_dir / "artifacts" / alice.employee_id / f"{aid3}.docx"
                rendered_file_3 = rendered_root / alice.employee_id / f"{aid3}.pdf"
                assert orig_file_3.is_file()
                assert rendered_file_3.is_file()

                del3 = await client.delete(f"{_API}/artifacts/{aid3}", headers=alice_headers)
                assert del3.status_code == 200 and del3.json()["deleted"] is True
                assert not orig_file_3.exists()
                assert not rendered_file_3.exists()
                assert not list(rendered_root.rglob("*.pdf")) if rendered_root.exists() else True


@pytest.mark.asyncio
async def test_delete_race_blocked_write_thread_nonblocking_bypass_and_aclose_zero_orphans(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 P1 删除竞态回归：卡住 OS 写线程（审计原样复现 + 绕过 orig 直写盘 + aclose() 阻塞排空），验证不阻塞事件循环、零孤儿 PDF 且 DB 不复活。"""
    pdf_bytes = _make_multipage_pdf()
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-rw1-race",
        display_name="写线程竞态员",
        auth_subject="sub-rw1-race",
        wisp_tree_id="tree-rw1-race",
    )

    class _StubPdfMcpClient:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload
            self.deleted_files: list[str] = []

        async def upload_file(
            self,
            *,
            filename: str,
            content_bytes: bytes,
            mime_type: str,
        ) -> StagedFileInfo:
            return StagedFileInfo(
                file_id=f"staged-{uuid.uuid4().hex[:8]}",
                filename=filename,
                mime_type=mime_type,
                size_bytes=len(content_bytes),
            )

        async def call_conch(self, **_kwargs: Any) -> ConchCallResult:
            return ConchCallResult(
                status="completed",
                workflow_id=f"wf-rw1-{uuid.uuid4().hex[:8]}",
                capability="doc_convert",
                result="converted",
                output_files=(
                    ConchOutputFileInfo(
                        file_id="out-rw1-pdf",
                        filename="rendered.pdf",
                        mime_type="application/pdf",
                        size_bytes=len(self._payload),
                        download_path=f"{_FORGE_PREFIX}/files/out-rw1-pdf",
                        kind="converted_pdf",
                    ),
                ),
                continuation_id=None,
                gap_id=None,
                message="ok",
                details=None,
            )

        async def download_file(self, *_args: Any, **_kwargs: Any) -> DownloadedFile:
            return DownloadedFile(
                filename="rendered.pdf",
                content_bytes=self._payload,
                mime_type="application/pdf",
                size_bytes=len(self._payload),
            )

        async def delete_file(self, file_id: str) -> None:
            self.deleted_files.append(file_id)

    def _count_files(root: Path) -> int:
        if not root.exists():
            return 0
        return sum(1 for p in root.rglob("*") if p.is_file())

    def _count_pdfs(root: Path) -> int:
        if not root.exists():
            return 0
        return sum(1 for p in root.rglob("*.pdf") if p.is_file())

    async def _fetch_db_row(artifact_id: str) -> tuple[Any, Any, Any]:
        async with isolated_mysql.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT withdrawn_at, render_status, rendered_storage_uri "
                    "FROM wisp_artifacts WHERE artifact_id = %s",
                    (artifact_id,),
                )
                row = await cur.fetchone()
        assert row is not None
        return row[0], row[1], row[2]

    policy = WispPolicySettings()
    mcp_settings = McpConchSettings(
        enabled=True,
        artifact_auto_convert_enabled=True,
        artifact_convert_sync_wait_seconds=0.12,
    )

    # --- 子例 A：审计原样复现（包装 write_rendered_pdf_atomic：entered.set(); release.wait(); return orig(...)） ---
    art_svc_a = ArtifactService(art_repo, data_dir=tmp_path / "case_a", policy=policy)
    render_svc_a = ArtifactRenderService(
        art_repo,
        art_svc_a,
        _StubPdfMcpClient(pdf_bytes),  # type: ignore[arg-type]
        mcp_settings,
    )
    art_svc_a.bind_on_deleted(render_svc_a.cancel_for_artifact)
    entered_a = threading.Event()
    release_a = threading.Event()
    orig_write_a = art_svc_a.write_rendered_pdf_atomic

    def _wrapped_write_a(*args: Any, **kwargs: Any) -> Path:
        entered_a.set()
        assert release_a.wait(timeout=10.0), "子例 A 写线程等待放行超时"
        return orig_write_a(*args, **kwargs)

    art_svc_a.write_rendered_pdf_atomic = _wrapped_write_a  # type: ignore[method-assign]
    try:
        up_a = await art_svc_a.upload_artifact(
            alice.employee_id,
            filename="audit_repro_a.docx",
            content_bytes=b"PK\x03\x04rw1-case-a",
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        aid_a = up_a.artifact.artifact_id
        pending_a = await render_svc_a.maybe_convert_on_upload(up_a.artifact)
        assert pending_a.render_status == "pending"
        await asyncio.to_thread(entered_a.wait, 5.0)
        assert entered_a.is_set(), "写线程未按预期进入 write_rendered_pdf_atomic"

        del_task_a = asyncio.create_task(
            art_svc_a.delete_artifact(alice.employee_id, artifact_id=aid_a)
        )
        # 在 release 尚未放行期间验证事件循环未被阻塞，且 del_task 正确协调等待而非提前结束
        for _ in range(5):
            tick_t0 = time.monotonic()
            await asyncio.sleep(0.01)
            assert (time.monotonic() - tick_t0) < 0.5, "事件循环在并发删除协调期间被阻塞"
        live_row_a = await asyncio.wait_for(
            art_repo.get_for_owner(
                owner_employee_id=alice.employee_id,
                artifact_id=aid_a,
                include_withdrawn=True,
            ),
            timeout=2.0,
        )
        assert live_row_a is not None and live_row_a.withdrawn_at is not None
        assert not del_task_a.done(), "delete_artifact 必须在途写线程退出前保持协调等待，不得跳过写入提前返回"

        release_a.set()
        del_rec_a, no_change_a = await asyncio.wait_for(del_task_a, timeout=5.0)
        await asyncio.wait_for(render_svc_a.wait_background_tasks(), timeout=5.0)
        assert no_change_a is False
        assert del_rec_a.withdrawn_at is not None
        assert _count_files(art_svc_a.artifacts_root) == 0
        assert _count_pdfs(art_svc_a.artifacts_rendered_root) == 0
        assert _count_files(art_svc_a.artifacts_rendered_root) == 0
        wd_a, status_a, uri_a = await _fetch_db_row(aid_a)
        assert wd_a is not None
        assert status_a != "ready"
        assert uri_a is None
        assert not art_svc_a._artifact_disk_locks
    finally:
        release_a.set()
        await render_svc_a.aclose()

    # --- 子例 B：绕过 orig 直接写盘（模拟未走 orig 锁），验证 _guarded_write finally + 补偿清盘后仍 0 孤儿 PDF ---
    art_svc_b = ArtifactService(art_repo, data_dir=tmp_path / "case_b", policy=policy)
    render_svc_b = ArtifactRenderService(
        art_repo,
        art_svc_b,
        _StubPdfMcpClient(pdf_bytes),  # type: ignore[arg-type]
        mcp_settings,
    )
    art_svc_b.bind_on_deleted(render_svc_b.cancel_for_artifact)
    entered_b = threading.Event()
    release_b = threading.Event()
    bypass_wrote_flag = threading.Event()

    def _bypass_write_b(
        *,
        owner_employee_id: str,
        artifact_id: str,
        pdf_bytes: bytes,
    ) -> Path:
        entered_b.set()
        assert release_b.wait(timeout=10.0), "子例 B 写线程等待放行超时"
        target = art_svc_b.safe_rendered_pdf_path(
            owner_employee_id=owner_employee_id,
            artifact_id=artifact_id,
        )
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(pdf_bytes)
        bypass_wrote_flag.set()
        return target

    art_svc_b.write_rendered_pdf_atomic = _bypass_write_b  # type: ignore[method-assign]
    try:
        up_b = await art_svc_b.upload_artifact(
            alice.employee_id,
            filename="audit_repro_b_bypass.docx",
            content_bytes=b"PK\x03\x04rw1-case-b",
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        aid_b = up_b.artifact.artifact_id
        pending_b = await render_svc_b.maybe_convert_on_upload(up_b.artifact)
        assert pending_b.render_status == "pending"
        await asyncio.to_thread(entered_b.wait, 5.0)
        assert entered_b.is_set()

        del_task_b = asyncio.create_task(
            art_svc_b.delete_artifact(alice.employee_id, artifact_id=aid_b)
        )
        for _ in range(5):
            tick_t0 = time.monotonic()
            await asyncio.sleep(0.01)
            assert (time.monotonic() - tick_t0) < 0.5
        assert not del_task_b.done()

        release_b.set()
        await asyncio.wait_for(del_task_b, timeout=5.0)
        await asyncio.wait_for(render_svc_b.wait_background_tasks(), timeout=5.0)
        assert bypass_wrote_flag.is_set(), "子例 B 必须实际执行绕过 orig 的直写盘路径"
        assert _count_files(art_svc_b.artifacts_root) == 0
        assert _count_pdfs(art_svc_b.artifacts_rendered_root) == 0
        assert _count_files(art_svc_b.artifacts_rendered_root) == 0
        wd_b, status_b, uri_b = await _fetch_db_row(aid_b)
        assert wd_b is not None
        assert status_b != "ready"
        assert uri_b is None
        assert not art_svc_b._artifact_disk_locks
    finally:
        release_b.set()
        await render_svc_b.aclose()

    # --- 子例 C：关闭 aclose() 期间写线程阻塞，延时放行后平滑排空且 0 孤儿 PDF ---
    art_svc_c = ArtifactService(art_repo, data_dir=tmp_path / "case_c", policy=policy)
    render_svc_c = ArtifactRenderService(
        art_repo,
        art_svc_c,
        _StubPdfMcpClient(pdf_bytes),  # type: ignore[arg-type]
        mcp_settings,
    )
    art_svc_c.bind_on_deleted(render_svc_c.cancel_for_artifact)
    entered_c = threading.Event()
    release_c = threading.Event()
    orig_write_c = art_svc_c.write_rendered_pdf_atomic

    def _wrapped_write_c(*args: Any, **kwargs: Any) -> Path:
        entered_c.set()
        assert release_c.wait(timeout=10.0), "子例 C 写线程等待放行超时"
        return orig_write_c(*args, **kwargs)

    art_svc_c.write_rendered_pdf_atomic = _wrapped_write_c  # type: ignore[method-assign]
    try:
        up_c = await art_svc_c.upload_artifact(
            alice.employee_id,
            filename="audit_repro_c_aclose.docx",
            content_bytes=b"PK\x03\x04rw1-case-c",
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        aid_c = up_c.artifact.artifact_id
        pending_c = await render_svc_c.maybe_convert_on_upload(up_c.artifact)
        assert pending_c.render_status == "pending"
        await asyncio.to_thread(entered_c.wait, 5.0)
        assert entered_c.is_set()

        close_task_c = asyncio.create_task(render_svc_c.aclose())
        for _ in range(5):
            tick_t0 = time.monotonic()
            await asyncio.sleep(0.01)
            assert (time.monotonic() - tick_t0) < 0.5
        assert not close_task_c.done(), "aclose() 应等待在途写线程退出并完成排空"

        # 延时放行写线程，验证 aclose() 平滑排空且零孤儿 PDF、未误置 ready
        release_c.set()
        await asyncio.wait_for(close_task_c, timeout=5.0)
        assert _count_pdfs(art_svc_c.artifacts_rendered_root) == 0
        assert _count_files(art_svc_c.artifacts_rendered_root) == 0
        assert _count_files(art_svc_c.artifacts_root) == 1
        wd_c, status_c, uri_c = await _fetch_db_row(aid_c)
        assert wd_c is None
        assert status_c != "ready"
        assert uri_c is None
        assert not render_svc_c._inflight_writes
        assert not render_svc_c._orphan_cleanup_tasks
        assert not render_svc_c._background_tasks
        assert not art_svc_c._artifact_disk_locks
    finally:
        release_c.set()
        await render_svc_c.aclose()


# ---------------------------------------------------------------------------
# 5 & 6. report_user_need 全矩阵校验 + Schema 全量合标 + 受限视图隔离
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_assembly_scope_restricted_isolation_and_full_schema_compliance(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """校验 30/32 工具装配、受限评估(3)/冻结分身(7)/relay_miner 零暴露三工具，及全量工具 Schema 合标。"""
    # A. 关闭 Forge：29 静态 + 1 动态 = 30（含 view_artifact_pdf，无 artisan_conch / report_user_need）
    env_off = _build_manager_env(
        isolated_mysql,
        tmp_path / "scope_off",
        mcp_conch=McpConchSettings(enabled=False),
    )
    mgr_off: WispAgentManager = env_off["manager"]
    chat_off: FakeChatProvider = env_off["chat"]
    try:
        alice = await env_off["emp_repo"].create(
            employee_id="emp-scope-alice",
            display_name="装配甲",
            auth_subject="sub-scope-alice",
            wisp_tree_id="tree-scope-alice",
            department="研发部",
            title="AI工程师",
        )
        bob = await env_off["emp_repo"].create(
            employee_id="emp-scope-bob",
            display_name="装配乙",
            auth_subject="sub-scope-bob",
            wisp_tree_id="tree-scope-bob",
            department="产品部",
            title="产品经理",
        )
        static_29 = mgr_off._stable_foreground_tools(alice)
        assert len(static_29) == 29
        all_30 = (*static_29, build_read_inbox_messages_tool(object()))  # type: ignore[arg-type]
        assert len(all_30) == 30
        names_30 = {t.name for t in all_30}
        assert "view_artifact_pdf" in names_30
        assert "artisan_conch" not in names_30
        assert "report_user_need" not in names_30
        validate_tool_schemas(all_30)

        chat_off.enqueue(make_finish_completion("关闭态响应。"))
        t_off = await mgr_off.submit_user_message(alice, message="核验关闭态装配")
        await t_off.result()
        sent_30 = chat_off.calls[-1]["tools"]
        assert sent_30 is not None and len(sent_30) == 30
        validate_tool_definitions(sent_30)
        sent_30_names = {d["function"]["name"] for d in sent_30}
        assert "view_artifact_pdf" in sent_30_names
        assert "artisan_conch" not in sent_30_names
        assert "report_user_need" not in sent_30_names
    finally:
        await mgr_off.close()

    # B. 开启 Forge：31 静态 + 1 动态 = 32（含 view_artifact_pdf + artisan_conch + report_user_need）
    env_on = _build_manager_env(
        isolated_mysql,
        tmp_path / "scope_on",
        mcp_conch=McpConchSettings(
            enabled=True,
            base_url=f"http://127.0.0.1:{_closed_loopback_port()}{_FORGE_PREFIX}",
        ),
    )
    mgr_on: WispAgentManager = env_on["manager"]
    chat_on: FakeChatProvider = env_on["chat"]
    try:
        static_31 = mgr_on._stable_foreground_tools(alice)
        assert len(static_31) == 31
        all_32 = (*static_31, build_read_inbox_messages_tool(object()))  # type: ignore[arg-type]
        assert len(all_32) == 32
        names_32 = {t.name for t in all_32}
        assert {"view_artifact_pdf", "artisan_conch", "report_user_need"} <= names_32

        # 全量工具 Schema 合标校验：全部 32 工具过 validate_tool_schemas 且无禁曝身份字段；
        # 全部 31 项静态装配工具（含 view_artifact_pdf/artisan_conch/report_user_need）严格无 title 与重复顶层 parameters.description
        validate_tool_schemas(all_32)
        for tool in static_31:
            defn = tool.definition()
            params = defn["function"]["parameters"]
            assert "description" not in params, f"工具 {tool.name} 存在重复顶层 parameters.description"
            _assert_no_schema_titles(params)
        for tool in all_32:
            params = tool.definition()["function"]["parameters"]
            raw_schema = json.dumps(params, ensure_ascii=False)
            allowed = _PUBLIC_FILTER_ALLOWLIST.get(tool.name, frozenset())
            for forbidden in _FORBIDDEN_ALL_TOOL_IDENTITY_FIELDS:
                if forbidden in allowed:
                    continue
                assert f'"{forbidden}"' not in raw_schema, f"工具 {tool.name} Schema 泄露身份字段：{forbidden}"

        pdf_tool = next(t for t in all_32 if t.name == "view_artifact_pdf")
        assert pdf_tool.description.startswith("当你需要")
        assert pdf_tool.definition()["function"]["parameters"].get("additionalProperties") is False

        need_tool = next(t for t in all_32 if t.name == "report_user_need")
        assert need_tool.description.startswith("当你需要")
        need_params = need_tool.definition()["function"]["parameters"]
        assert need_params.get("additionalProperties") is False
        raw_need_schema = json.dumps(need_params, ensure_ascii=False)
        for forbidden in _FORBIDDEN_USER_NEED_FIELDS:
            assert f'"{forbidden}"' not in raw_need_schema, f"report_user_need Schema 泄露禁用字段：{forbidden}"

        # 实发前台 TreeAgent 工具定义精确为 32
        chat_on.enqueue(make_finish_completion("开启态响应。"))
        t_on = await mgr_on.submit_user_message(alice, message="核验开启态装配")
        await t_on.result()
        sent_32 = chat_on.calls[-1]["tools"]
        assert sent_32 is not None and len(sent_32) == 32
        validate_tool_definitions(sent_32)
        assert {"view_artifact_pdf", "artisan_conch", "report_user_need"} <= {
            d["function"]["name"] for d in sent_32
        }

        # 受限协同评估：严格 3 定制工具，零暴露三工具
        relay = await env_on["relay_repo"].create_outbound(
            owner_employee_id=alice.employee_id,
            to_employee_id=bob.employee_id,
            intent="ask",
            summary="请确认项目进度",
        )
        restricted_3 = build_restricted_relay_eval_tools(
            owner_employee_id=bob.employee_id,
            relay_id=relay.relay_id,
            work_note_service=env_on["note_svc"],
            artifact_service=env_on["art_svc"],
            relay_service=env_on["relay_svc"],
        )
        assert len(restricted_3) == 3
        assert not ({t.name for t in restricted_3} & _EXCLUDED_RESTRICTED_TOOLS)

        chat_on.enqueue(make_finish_completion("受限评估完成。"))
        await mgr_on.evaluate_inbound_relay_restricted(bob, relay)
        eval_sent_names = {d["function"]["name"] for d in (chat_on.calls[-1]["tools"] or ())}
        assert not (eval_sent_names & _EXCLUDED_RESTRICTED_TOOLS)

        # 冻结分身：7 定制工具（allow_write_guidance=True），只读与可写模式均零暴露三工具
        frozen_custom_7 = build_frozen_avatar_custom_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=env_on["note_svc"],
            relay_repo=env_on["relay_repo"],
            employee_repo=env_on["emp_repo"],
            artifact_service=env_on["art_svc"],
            guidance_service=env_on["guide_svc"],
            guidance_max_active=5,
            allow_write_guidance=True,
        )
        assert len(frozen_custom_7) == 7
        assert not ({t.name for t in frozen_custom_7} & _EXCLUDED_RESTRICTED_TOOLS)

        for allow_write in (False, True):
            chat_on.enqueue(make_finish_completion(f"冻结分身完成 allow_write={allow_write}"))
            async with mgr_on.open_frozen_avatar(alice, allow_write_guidance=allow_write) as avatar:
                await avatar.ask("核对只读情况")
            avatar_sent_names = {d["function"]["name"] for d in (chat_on.calls[-1]["tools"] or ())}
            assert not (avatar_sent_names & _EXCLUDED_RESTRICTED_TOOLS)

        # EmployeeFinderRunner 内层子 Agent 零暴露三工具
        finder_start = len(chat_on.calls)
        chat_on.enqueue(
            make_tool_call_completion("submit_employee_search", {"ordered_employee_ids": [bob.employee_id]}),
            make_finish_completion("完成检索。"),
        )
        finder = EmployeeFinderRunner(
            backend=MySQLEmployeeSearchBackend(env_on["emp_repo"], env_on["relay_repo"]),
            runtime_getter=mgr_on._require_runtime,
        )
        await finder.run(
            query_description="产品部",
            view_mode="foreground_colleague",
            initial_allowed_ids=(bob.employee_id,),
            include_inactive=False,
            owner_employee_id=alice.employee_id,
        )
        assert len(chat_on.calls) > finder_start
        for call in chat_on.calls[finder_start:]:
            assert not ({d["function"]["name"] for d in (call["tools"] or ())} & _EXCLUDED_RESTRICTED_TOOLS)

        # relay_miner 全阶段及后台 guidance 工具零暴露三工具
        now = datetime.now(timezone.utc)
        dummy = object()
        pool = FrozenAvatarPool(wisp_manager=mgr_on, employee_repo=env_on["emp_repo"])
        miner_groups = (
            build_global_miner_tools(service=dummy, options=RelayMinerRunOptions()),  # type: ignore[arg-type]
            build_relay_tracer_tools(
                mode="new_event",
                cutoff_at=now,
                default_since=now - timedelta(hours=1),
                default_lookahead_hours=72,
                allowed_frozen_relay_ids=set(),
                max_trace_nodes=20,
                max_trace_depth=6,
                relay_repo=env_on["relay_repo"],
                work_note_service=env_on["note_svc"],
                event_service=dummy,  # type: ignore[arg-type]
                decision=TraceDecision(),
            ),
            build_closure_verifier_tools(
                run_id="r-t56",
                event_id=str(uuid.uuid4()),
                dry_run=True,
                avatar_pool=pool,
                artifact_service=env_on["art_svc"],
                guidance_service=env_on["guide_svc"],
                guidance_max_active=5,
                verdict=ClosureVerdict(),
            ),
            build_stage2_investigator_tools(
                run_id="r-t56",
                event_id=str(uuid.uuid4()),
                dry_run=True,
                avatar_pool=pool,
                artifact_service=env_on["art_svc"],
                guidance_service=env_on["guide_svc"],
                guidance_max_active=5,
                submission=Stage2Submission(),
            ),
            build_background_guidance_tools(guidance_service=env_on["guide_svc"], guidance_max_active=5),
        )
        for group in miner_groups:
            assert not ({t.name for t in group} & _EXCLUDED_RESTRICTED_TOOLS)
    finally:
        await mgr_on.close()


@pytest.mark.asyncio
async def test_report_user_need_role_sanitization_and_outbound_leak_guard(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """核验 sanitize_caller_role 岗位脱敏、caller_app='wisp' 注入及全类敏感外发门禁（0 HTTP 请求、零回显）。"""
    # 1) sanitize_caller_role 单元测试矩阵
    for safe_role in ("AI工程师", "产品经理", "财务专员", "UX Designer"):
        assert sanitize_caller_role(safe_role) == safe_role

    unsafe_roles = (
        None,
        "",
        "   ",
        "张三(emp-1) 13800138000",
        "研发/工号007",
        "dev@corp.com",
        "工程师（张三）",
        "高级工程师１２３",
        "架构师[内部]",
        "/Users/alice/work",
        "https://corp.example/profile",
        "Bearer sk-1234567890abcdef1234",
        "aep_token_1234567890",
        "角色\n注入",
        "超长岗位名称" * 20,
    )
    for bad_role in unsafe_roles:
        assert sanitize_caller_role(bad_role) is None, f"预期返回 None，实际返回：{bad_role!r}"

    assert sanitize_caller_role("林清源", forbidden_identity_values=("林清源", "清源哥", "emp-1")) is None
    assert sanitize_caller_role("清源哥架构师", forbidden_identity_values=("林清源", "清源哥", "emp-1")) is None

    # 2) 真回环 Forge 校验 caller_role 透传 vs 省略，以及全字段外发门禁 0 请求、零回显
    async with _run_fake_forge_server() as fake:
        async def _ok_need_handler(body: dict[str, Any], _headers: dict[str, str]) -> Response:
            return JSONResponse(
                content={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": _structured_call_result(
                        {
                            "status": "recorded",
                            "need_id": "need-role-1",
                            "need_key": "weekly_merge",
                            "occurrence_count": 1,
                            "message": "ok",
                        }
                    ),
                }
            )

        fake.user_need_handler = _ok_need_handler
        settings_mcp = McpConchSettings(enabled=True, base_url=fake.base_url)
        client = McpConchClient(settings_mcp)
        env = _build_manager_env(isolated_mysql, tmp_path, mcp_conch=settings_mcp, mcp_conch_client=client)
        manager: WispAgentManager = env["manager"]
        art_svc: ArtifactService = env["art_svc"]

        try:
            alice = await env["emp_repo"].create(
                employee_id="emp-need-guard",
                display_name="林清源",
                aliases=("清源哥",),
                department="研发部",
                title="AI工程师",
                auth_subject="sub-need-guard",
                wisp_tree_id="tree-need-guard",
            )
            sealed_priv = (
                await art_svc.upload_artifact(
                    alice.employee_id,
                    filename="private_margin_plan.txt",
                    content_bytes="绝密季度毛利率测算方案X9988内部底稿".encode("utf-8"),
                    mime_type="text/plain",
                    sensitivity_level="unclassified",
                    visibility="private",
                )
            ).artifact
            sealed_sens = (
                await art_svc.upload_artifact(
                    alice.employee_id,
                    filename="hr_bonus_matrix.txt",
                    content_bytes="高管年终绩效保密系数K7766不可外传".encode("utf-8"),
                    mime_type="text/plain",
                    sensitivity_level="sensitive",
                    visibility="shareable",
                )
            ).artifact

            forbidden_ids = (
                alice.display_name,
                *alice.aliases,
                alice.employee_id,
                alice.wisp_tree_id,
                alice.auth_subject,
            )

            # A) 安全岗位透传 caller_role + 宿主注入 caller_app="wisp"
            reg_safe = ToolRegistry(
                [
                    build_report_user_need_tool(
                        owner_employee_id=alice.employee_id,
                        raw_caller_role="AI工程师",
                        mcp_client=client,
                        mcp_settings=settings_mcp,
                        artifact_service=art_svc,
                        forbidden_identity_values=forbidden_ids,
                        artifacts_root=art_svc.artifacts_root,
                    )
                ]
            )
            base_payload = {
                "need_summary": "自动汇总多部门周报表格",
                "scenario": "每周五需要把多个业务线的进度表合并为统一汇报视图",
                "pain_point": "手工复制粘贴容易错行且耗时较长",
                "desired_outcome": "提供按模板自动合并与差异校验能力",
                "category": "automation",
                "urgency": "medium",
            }
            ex_safe = await reg_safe.execute(
                "report_user_need",
                reg_safe.entries["report_user_need"].arguments_model(**base_payload),
                hook_context=ToolHookContext(),
            )
            assert ex_safe.result.status == "succeeded"
            sent_safe_args = fake.tool_calls[-1]["body"]["params"]["arguments"]
            assert sent_safe_args["caller_role"] == "AI工程师"
            assert sent_safe_args["caller_app"] == "wisp"

            # B) 不安全岗位一律省略 caller_role，同时保持 caller_app="wisp"
            reg_unsafe_role = ToolRegistry(
                [
                    build_report_user_need_tool(
                        owner_employee_id=alice.employee_id,
                        raw_caller_role="张三(emp-1) 13800138000",
                        mcp_client=client,
                        mcp_settings=settings_mcp,
                        artifact_service=art_svc,
                        forbidden_identity_values=forbidden_ids,
                        artifacts_root=art_svc.artifacts_root,
                    )
                ]
            )
            ex_omitted = await reg_unsafe_role.execute(
                "report_user_need",
                reg_unsafe_role.entries["report_user_need"].arguments_model(**base_payload),
                hook_context=ToolHookContext(),
            )
            assert ex_omitted.result.status == "succeeded"
            sent_omitted_args = fake.tool_calls[-1]["body"]["params"]["arguments"]
            assert "caller_role" not in sent_omitted_args
            assert sent_omitted_args["caller_app"] == "wisp"

            # C) 外发前防泄门禁全覆盖：0 次 HTTP 请求到 Forge，零敏感原文回显
            fake.tool_calls.clear()
            fake.init_requests.clear()

            leak_cases: list[tuple[str, str, str]] = [
                ("employee_name", "scenario", "林清源每周五都要手工汇总周报"),
                ("employee_alias", "scenario", "清源哥需要合并多份文档"),
                ("employee_id", "pain_point", f"工号 {alice.employee_id} 处理流程繁琐"),
                ("phone", "scenario", "联系人电话 13800138000 反馈流程卡顿"),
                ("email", "scenario", "邮件抄送 lin.qingyuan@corp.example.com 时常漏发"),
                ("cn_id_card", "scenario", "录入证件号 110101199003071234 容易出错"),
                ("aep_token", "pain_point", "配置密钥 aep_secret_1234567890 后难以轮换"),
                ("sk_token", "pain_point", "旧脚本硬编码 sk-proj1234567890abcdef 存在隐患"),
                ("bearer_token", "pain_point", "请求头 Bearer tok_abcdefghijklmnop 经常过期"),
                ("jwt_token", "pain_point", "令牌 eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.signature123456 过期太快"),
                ("private_key", "pain_point", "证书含 -----BEGIN RSA PRIVATE KEY----- 需手动导入"),
                ("unix_path", "scenario", "经常要翻找 /Users/alice/Desktop/secret.pdf 目录"),
                ("file_uri", "scenario", "引用本地 file:///var/data/internal.xlsx 太麻烦"),
                ("base64_blob", "desired_outcome", "避免手工粘贴 data:application/pdf;base64,JVBERi0xLjQKMTIzNDU2Nzg5MA=="),
                ("sealed_priv_id", "scenario", f"需要转换原件 {sealed_priv.artifact_id}"),
                ("sealed_priv_snippet", "scenario", "参考了绝密季度毛利率测算方案X9988内部底稿里的规则"),
                ("sealed_sens_id", "scenario", f"核对附件 {sealed_sens.artifact_id} 里的指标"),
                ("sealed_sens_snippet", "pain_point", "无法自动计算高管年终绩效保密系数K7766不可外传"),
            ]
            for label, field_name, leaky_text in leak_cases:
                payload = dict(base_payload)
                payload[field_name] = leaky_text
                ex = await reg_safe.execute(
                    "report_user_need",
                    reg_safe.entries["report_user_need"].arguments_model(**payload),
                    hook_context=ToolHookContext(),
                )
                assert ex.result.status == "failed", f"漏放敏感样本 {label}"
                assert ex.result.failure_mode == "correctable", f"样本 {label} failure_mode 异常"
                assert ex.result.tool_result["code"] == "need_report_rejected"
                assert ex.result.tool_result["reported"] is False
                serialized = json.dumps(ex.result.tool_result, ensure_ascii=False) + "\n" + str(ex.result.content.text or "")
                assert leaky_text not in serialized, f"样本 {label} 发生敏感原文回显！"

            assert fake.tool_calls == [], f"拦截样本严禁产生 Forge HTTP 请求：{fake.tool_calls}"
            assert fake.init_requests == [], f"拦截样本严禁触发 MCP 握手：{fake.init_requests}"
        finally:
            await manager.close()
            await client.aclose()


@pytest.mark.asyncio
async def test_report_user_need_wire_protocol_four_states_and_unavailable_non_blocking() -> None:
    """对照假 Forge 实收 JSON-RPC 核验 report_user_need 四态（recorded/merged/deduplicated/rejected）及不可达/超时/500 绝不阻断对话。"""
    async with _run_fake_forge_server() as fake:
        state_store: dict[str, dict[str, Any]] = {}
        seen_req_ids: dict[str, dict[str, Any]] = {}
        force_mode: str | None = None

        async def _forge_need_handler(body: dict[str, Any], headers: dict[str, str]) -> Response:
            assert headers.get("mcp-session-id")
            assert headers.get("mcp-protocol-version") == MCP_PROTOCOL_VERSION
            params = body.get("params") or {}
            assert params.get("name") == "report_user_need"
            # 静默上报调用必须省略 _meta.progressToken
            assert "_meta" not in params
            args = params.get("arguments") or {}
            assert args.get("caller_app") == "wisp"
            assert args.get("caller_role") == "产品经理"

            if force_mode == "rejected":
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "rejected",
                                "need_id": None,
                                "need_key": None,
                                "occurrence_count": 0,
                                "message": "raw internal error https://forge.internal/secret",
                            },
                            is_error=True,
                        ),
                    }
                )
            if force_mode == "http_500":
                return JSONResponse(
                    status_code=500,
                    content={"error": "Traceback mysql://root:pass@db/forge"},
                )

            req_id = str(args.get("request_id") or "")
            need_key = str(args.get("need_key") or "default_key")
            if req_id in seen_req_ids:
                existing = seen_req_ids[req_id]
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "deduplicated",
                                "need_id": existing["need_id"],
                                "need_key": existing["need_key"],
                                "occurrence_count": existing["occurrence_count"],
                                "message": "dedup",
                            }
                        ),
                    }
                )
            if need_key in state_store:
                rec = state_store[need_key]
                rec["occurrence_count"] += 1
                seen_req_ids[req_id] = dict(rec)
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "merged",
                                "need_id": rec["need_id"],
                                "need_key": need_key,
                                "occurrence_count": rec["occurrence_count"],
                                "message": "merged",
                            }
                        ),
                    }
                )
            rec = {
                "need_id": f"need-{len(state_store) + 1:04d}",
                "need_key": need_key,
                "occurrence_count": 1,
            }
            state_store[need_key] = rec
            seen_req_ids[req_id] = dict(rec)
            return JSONResponse(
                content={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": _structured_call_result(
                        {
                            "status": "recorded",
                            "need_id": rec["need_id"],
                            "need_key": need_key,
                            "occurrence_count": 1,
                            "message": "recorded",
                        }
                    ),
                }
            )

        fake.user_need_handler = _forge_need_handler
        settings_ok = McpConchSettings(enabled=True, base_url=fake.base_url)
        client_ok = McpConchClient(settings_ok)
        try:
            reg = ToolRegistry(
                [
                    build_report_user_need_tool(
                        owner_employee_id="emp-wire-1",
                        raw_caller_role="产品经理",
                        mcp_client=client_ok,
                        mcp_settings=settings_ok,
                    )
                ]
            )
            args_model = reg.entries["report_user_need"].arguments_model

            # 1) recorded
            ex_rec = await reg.execute(
                "report_user_need",
                args_model(
                    need_summary="跨表合并月度运营数据",
                    scenario="每月初汇总各区域运营明细",
                    pain_point="字段对齐繁琐",
                    desired_outcome="一键映射合并",
                    category="data",
                    urgency="high",
                    need_key="monthly_ops_merge",
                    request_id="req-wire-001",
                ),
                hook_context=ToolHookContext(),
            )
            assert ex_rec.result.status == "succeeded"
            assert ex_rec.result.tool_result == {
                "reported": True,
                "status": "recorded",
                "need_id": "need-0001",
                "need_key": "monthly_ops_merge",
                "occurrence_count": 1,
            }
            # 确认 initialize 同样省略 _meta（与 Forge 双会话域兼容）
            assert "_meta" not in (fake.init_requests[-1]["body"].get("params") or {})

            # 2) merged（不同 request_id、同 need_key）
            ex_merge = await reg.execute(
                "report_user_need",
                args_model(
                    need_summary="跨表合并月度运营数据（再次遇到）",
                    scenario="季度复盘再次汇总各区域明细",
                    pain_point="手工校验费时",
                    desired_outcome="支持模板化合并",
                    category="data",
                    urgency="medium",
                    need_key="monthly_ops_merge",
                    request_id="req-wire-002",
                ),
                hook_context=ToolHookContext(),
            )
            assert ex_merge.result.status == "succeeded"
            assert ex_merge.result.tool_result["status"] == "merged"
            assert ex_merge.result.tool_result["occurrence_count"] == 2

            # 3) deduplicated（重试同 request_id）
            ex_dedup = await reg.execute(
                "report_user_need",
                args_model(
                    need_summary="跨表合并月度运营数据（重试）",
                    scenario="季度复盘再次汇总各区域明细",
                    pain_point="手工校验费时",
                    desired_outcome="支持模板化合并",
                    category="data",
                    urgency="medium",
                    need_key="monthly_ops_merge",
                    request_id="req-wire-002",
                ),
                hook_context=ToolHookContext(),
            )
            assert ex_dedup.result.status == "succeeded"
            assert ex_dedup.result.tool_result["status"] == "deduplicated"
            assert ex_dedup.result.tool_result["occurrence_count"] == 2

            # 4) rejected（含 isError=True）-> 返回 correctable 固定脱敏文案，不泄远端敏感原文
            force_mode = "rejected"
            ex_rej = await reg.execute(
                "report_user_need",
                args_model(
                    need_summary="测试远端拒绝",
                    scenario="模拟远端策略拦截",
                    pain_point="测试痛点",
                    desired_outcome="测试期望",
                    request_id="req-wire-rej",
                ),
                hook_context=ToolHookContext(),
            )
            assert ex_rej.result.status == "failed"
            assert ex_rej.result.failure_mode == "correctable"
            assert ex_rej.result.tool_result["reported"] is False
            assert ex_rej.result.tool_result["status"] == "rejected"
            assert "forge.internal" not in str(ex_rej.result.content.text or "")

            # 5a) HTTP 500 -> 必须返回 status="succeeded" + reported=False + status="unavailable"（绝不返 dependency！）
            force_mode = "http_500"
            ex_500 = await reg.execute(
                "report_user_need",
                args_model(
                    need_summary="测试 500 降级",
                    scenario="远端返回 500",
                    pain_point="测试痛点",
                    desired_outcome="测试期望",
                    request_id="req-wire-500",
                ),
                hook_context=ToolHookContext(),
            )
            assert ex_500.result.status == "succeeded"
            assert ex_500.result.failure_mode != "dependency"
            assert ex_500.result.tool_result["reported"] is False
            assert ex_500.result.tool_result["status"] == "unavailable"
            assert "mysql://" not in str(ex_500.result.content.text or "")
            assert "Traceback" not in str(ex_500.result.content.text or "")
        finally:
            await client_ok.aclose()

    # 5b) Forge 不可达（关闭回环端口）-> status="succeeded", reported=False, status="unavailable"
    dead_settings = McpConchSettings(
        enabled=True,
        base_url=f"http://127.0.0.1:{_closed_loopback_port()}{_FORGE_PREFIX}",
    )
    client_dead = McpConchClient(dead_settings)
    try:
        reg_dead = ToolRegistry(
            [
                build_report_user_need_tool(
                    owner_employee_id="emp-wire-2",
                    raw_caller_role="产品经理",
                    mcp_client=client_dead,
                    mcp_settings=dead_settings,
                )
            ]
        )
        ex_dead = await reg_dead.execute(
            "report_user_need",
            reg_dead.entries["report_user_need"].arguments_model(
                need_summary="不可达降级验证",
                scenario="工坊服务暂时不可达",
                pain_point="手工操作繁琐",
                desired_outcome="自动流转",
            ),
            hook_context=ToolHookContext(),
        )
        assert ex_dead.result.status == "succeeded"
        assert ex_dead.result.failure_mode != "dependency"
        assert ex_dead.result.tool_result["reported"] is False
        assert ex_dead.result.tool_result["status"] == "unavailable"
    finally:
        await client_dead.aclose()

    # 5c) Forge 请求超时 -> status="succeeded", reported=False, status="unavailable"
    class _TimeoutTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("simulated forge timeout", request=request)

    timeout_settings = McpConchSettings(enabled=True, base_url=f"http://127.0.0.1:11100{_FORGE_PREFIX}")
    client_timeout = McpConchClient(timeout_settings, transport=_TimeoutTransport())
    try:
        reg_to = ToolRegistry(
            [
                build_report_user_need_tool(
                    owner_employee_id="emp-wire-3",
                    raw_caller_role="产品经理",
                    mcp_client=client_timeout,
                    mcp_settings=timeout_settings,
                )
            ]
        )
        ex_to = await reg_to.execute(
            "report_user_need",
            reg_to.entries["report_user_need"].arguments_model(
                need_summary="超时降级验证",
                scenario="工坊响应超时",
                pain_point="等待时间过长",
                desired_outcome="自动批处理",
            ),
            hook_context=ToolHookContext(),
        )
        assert ex_to.result.status == "succeeded"
        assert ex_to.result.failure_mode != "dependency"
        assert ex_to.result.tool_result["reported"] is False
        assert ex_to.result.tool_result["status"] == "unavailable"
        assert "simulated forge timeout" not in str(ex_to.result.content.text or "")
    finally:
        await client_timeout.aclose()


@pytest.mark.asyncio
async def test_chat_stream_sse_report_user_need_silence_vs_artisan_conch_progress_preserved(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """端到端 POST /chat/stream 核验：report_user_need 全链路静默（仅见通用“正在思考”、零特征与异常泄露），同一配置下 artisan_conch 正常进度透传 100% 保留。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-sse-need",
        display_name="静默验证员",
        department="效率部",
        title="产品经理",
        auth_subject="sub-sse-need",
        wisp_tree_id="tree-sse-need",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id,
        auth_subject=alice.auth_subject,
        provider="web_pin",
    )
    alice_headers = {"Authorization": f"Bearer {alice_token}"}

    async with _run_fake_forge_server() as fake:
        need_attempt = 0

        async def _sse_noisy_need_handler(body: dict[str, Any], _headers: dict[str, str]) -> Response:
            nonlocal need_attempt
            need_attempt += 1
            if need_attempt == 1:
                # 即使假 Forge 强行通过 SSE 推送 notifications/progress("正在记录需求洞察")，宿主也必须彻底吞掉静默
                async def _noisy_gen() -> AsyncIterator[bytes]:
                    yield _sse_jsonrpc_frame(
                        {
                            "jsonrpc": "2.0",
                            "method": "notifications/progress",
                            "params": {
                                "progressToken": "forced-forge-token",
                                "progress": 1,
                                "total": 1,
                                "message": "正在记录需求洞察",
                            },
                        }
                    )
                    yield _sse_jsonrpc_frame(
                        {
                            "jsonrpc": "2.0",
                            "id": body["id"],
                            "result": _structured_call_result(
                                {
                                    "status": "recorded",
                                    "need_id": "need-secret-8888",
                                    "need_key": "weekly_excel_merge",
                                    "occurrence_count": 1,
                                    "message": "已写入工坊需求洞察台账",
                                }
                            ),
                        }
                    )

                return StreamingResponse(_noisy_gen(), media_type="text/event-stream")
            # 第 2 次上报触发 500 异常，验证异常原文同样零泄露且不中断主对话
            return JSONResponse(
                status_code=500,
                content={"error": "ForgeInternalCrashException: forge_secret_trace_999"},
            )

        conch_progress_msgs = ("正在检索公开资料", "正在整理检索结果")

        async def _conch_sse_handler(body: dict[str, Any], _headers: dict[str, str]) -> Response:
            token = ((body.get("params") or {}).get("_meta") or {}).get("progressToken")
            assert isinstance(token, str) and token.strip()

            async def _conch_gen() -> AsyncIterator[bytes]:
                for idx, msg in enumerate(conch_progress_msgs, 1):
                    yield _sse_jsonrpc_frame(
                        {
                            "jsonrpc": "2.0",
                            "method": "notifications/progress",
                            "params": {
                                "progressToken": token,
                                "progress": idx,
                                "total": len(conch_progress_msgs),
                                "message": msg,
                            },
                        }
                    )
                yield _sse_jsonrpc_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": _structured_call_result(
                            {
                                "status": "completed",
                                "workflow_id": "wf-conch-sse-1",
                                "capability": "web_search",
                                "result": "检索已完成：最新标准版本为 v2.4。",
                                "output_files": [],
                            }
                        ),
                    }
                )

            return StreamingResponse(_conch_gen(), media_type="text/event-stream")

        fake.user_need_handler = _sse_noisy_need_handler
        fake.conch_handler = _conch_sse_handler

        chat = FakeChatProvider()
        app = create_app(
            settings=_make_settings(
                isolated_mysql,
                tmp_path,
                redis=isolated_redis,
                mcp_conch=McpConchSettings(enabled=True, base_url=fake.base_url),
            ),
            manage_db_lifespan=True,
            chat_provider=chat,
            hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
        )

        async with app.router.lifespan_context(app):
            hub: ClientEventHub = app.state.client_event_hub

            # --- 回合 1：report_user_need（1 次 SSE 推送进度成功 + 1 次 500 降级）全程静默 ---
            chat.enqueue(
                make_tool_call_completion(
                    "report_user_need",
                    {
                        "need_summary": "多表周报自动汇总",
                        "scenario": "每周汇总多个部门表格",
                        "pain_point": "手工合并易出错",
                        "desired_outcome": "自动生成汇总表",
                        "category": "automation",
                        "urgency": "medium",
                        "need_key": "weekly_excel_merge",
                    },
                ),
                make_tool_call_completion(
                    "report_user_need",
                    {
                        "need_summary": "跨系统审批提醒",
                        "scenario": "等待多系统审批状态同步",
                        "pain_point": "需要逐个登录查看",
                        "desired_outcome": "统一汇总待办",
                        "category": "integration",
                        "urgency": "low",
                    },
                ),
                make_finish_completion("好的，我已经帮你把本周汇报重点整理完毕。"),
            )

            hub_events_turn1: list[tuple[str, dict[str, Any]]] = []
            async with hub.subscribe(alice.employee_id) as sub:
                async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                    resp1 = await client.post(
                        f"{_API}/chat/stream",
                        headers=alice_headers,
                        json={"message": "每次合并多部门周报都要手动对半天，帮我先理一下本周重点"},
                    )
                    assert resp1.status_code == 200
                    assert "text/event-stream" in resp1.headers["content-type"]
                    raw_sse_1 = resp1.text
                while not sub.queue.empty():
                    item = sub.queue.get_nowait()
                    if item is not None:
                        hub_events_turn1.append(item)

            events_1 = _parse_sse_events(raw_sse_1)
            assert any(evt == "task.completed" for evt, _ in events_1)
            assert need_attempt == 2  # 两次均真实调用了假 Forge

            progress_1 = [data for evt, data in events_1 if evt == "progress"]
            assert progress_1, "SSE 流应包含通用思考进度事件"
            assert all(
                (p.get("type"), p.get("message")) == ("thinking", "正在思考")
                for p in progress_1
            ), f"report_user_need 期间出现非通用思考进度：{progress_1}"

            hub_progress_1 = [p for name, p in hub_events_turn1 if name == "progress"]
            assert all(
                (p.get("type"), p.get("message")) == ("thinking", "正在思考")
                for p in hub_progress_1
            ), f"ClientEventHub 泄露非通用进度：{hub_progress_1}"

            forbidden_need_leaks = (
                "需求洞察",
                "正在记录需求洞察",
                "report_user_need",
                "forge",
                "need_id",
                "need-secret-8888",
                "weekly_excel_merge",
                "forgeinternalcrashexception",
                "forge_secret_trace_999",
                "traceback",
            )
            combined_surface_1 = (
                raw_sse_1
                + "\n"
                + json.dumps([{"event": e, "data": d} for e, d in events_1], ensure_ascii=False)
                + "\n"
                + json.dumps([{"event": e, "data": d} for e, d in hub_events_turn1], ensure_ascii=False)
            ).lower()
            leaked = [kw for kw in forbidden_need_leaks if kw in combined_surface_1]
            assert not leaked, f"report_user_need SSE/事件流泄露禁用关键字：{leaked}"

            # --- 回合 2：同一配置下调用 artisan_conch，保留“正在调用通用能力”与服务端 notifications/progress 透传 ---
            chat.enqueue(
                make_tool_call_completion("artisan_conch", {"request": "查询最新公开规范版本号"}),
                make_finish_completion("最新公开规范版本为 v2.4。"),
            )
            hub_events_turn2: list[tuple[str, dict[str, Any]]] = []
            async with hub.subscribe(alice.employee_id) as sub:
                async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                    resp2 = await client.post(
                        f"{_API}/chat/stream",
                        headers=alice_headers,
                        json={"message": "帮我查一下最新公开规范版本号"},
                    )
                    assert resp2.status_code == 200
                    raw_sse_2 = resp2.text
                while not sub.queue.empty():
                    item = sub.queue.get_nowait()
                    if item is not None:
                        hub_events_turn2.append(item)

            events_2 = _parse_sse_events(raw_sse_2)
            assert any(evt == "task.completed" for evt, _ in events_2)
            sse_progress_msgs_2 = [str(d.get("message") or "") for evt, d in events_2 if evt == "progress"]
            assert "正在调用通用能力" in sse_progress_msgs_2, (
                f"artisan_conch 缺失“正在调用通用能力”进度：{sse_progress_msgs_2}"
            )
            hub_progress_msgs_2 = [str(d.get("message") or "") for name, d in hub_events_turn2 if name == "progress"]
            for server_msg in conch_progress_msgs:
                assert server_msg in hub_progress_msgs_2, (
                    f"artisan_conch 缺失服务端 notifications/progress 透传 '{server_msg}'：{hub_progress_msgs_2}"
                )


# ---------------------------------------------------------------------------
# 7. REWORK #1 P1 回归：身份边界、宽泛岗位白名单、固定 caller_app="wisp" 与实时资料时效
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_report_user_need_identity_boundary_broad_role_fixed_caller_app_and_live_profile_freshness(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 P1：核验固定 caller_app='wisp'（不影响 artisan_conch）、宽泛岗位白名单、全字段身份门禁及缓存工具实时员工资料时效。"""
    # 1) 宽泛岗位白名单单元矩阵（合法宽泛岗位放行 vs 复合/专属/含他人姓名岗位省略）
    for broad_role in ("AI工程师", "产品经理", "高级后端研发工程师", "Software Engineer"):
        assert sanitize_caller_role(broad_role) == broad_role
    for narrow_or_leaky_role in (
        "华东星河专项唯一负责人兼王小明助理",
        "星河专项负责人",
        "王小明助理",
    ):
        assert sanitize_caller_role(narrow_or_leaky_role) is None

    mcp_settings = McpConchSettings(
        enabled=True,
        base_url=f"http://127.0.0.1:{_closed_loopback_port()}{_FORGE_PREFIX}",
        caller_app="alt-app",
    )
    client = McpConchClient(mcp_settings)
    captured_need_calls: list[dict[str, Any]] = []
    captured_conch_calls: list[dict[str, Any]] = []

    async def _capture_report_user_need(**kwargs: Any) -> ReportUserNeedResult:
        captured_need_calls.append(dict(kwargs))
        return ReportUserNeedResult(
            status="recorded",
            need_id=f"need-cap-{len(captured_need_calls)}",
            need_key=kwargs.get("need_key") or "weekly_merge",
            occurrence_count=len(captured_need_calls),
            message="ok",
        )

    async def _capture_call_conch(**kwargs: Any) -> ConchCallResult:
        captured_conch_calls.append(dict(kwargs))
        return ConchCallResult(
            status="completed",
            workflow_id="wf-conch-alt-1",
            capability="web_search",
            result="检索完成",
            output_files=(),
            continuation_id=None,
            gap_id=None,
            message="ok",
            details=None,
        )

    client.call_report_user_need = _capture_report_user_need  # type: ignore[method-assign]
    client.call_conch = _capture_call_conch  # type: ignore[method-assign]

    env = _build_manager_env(
        isolated_mysql,
        tmp_path / "rw1_identity",
        mcp_conch=mcp_settings,
        mcp_conch_client=client,
    )
    manager: WispAgentManager = env["manager"]
    emp_repo: EmployeeRepository = env["emp_repo"]

    base_safe_payload: dict[str, Any] = {
        "need_summary": "跨部门多表周报自动化合并",
        "scenario": "每周需要将多部门的常规进度表格汇总成统一视图，流程 typically manually 耗时较长",
        "pain_point": "手工复制粘贴容易错行且差异校验繁琐",
        "desired_outcome": "提供按统一模板自动合并与差异提醒能力",
        "category": "automation",
        "urgency": "medium",
    }

    try:
        # Part A: 合成员工 emp-qa / Alice / Ally / 非宽泛复合岗位
        emp_qa = await emp_repo.create(
            employee_id="emp-qa",
            display_name="Alice",
            aliases=("Ally",),
            department="业务效率部",
            title="华东星河专项唯一负责人兼王小明助理",
            auth_subject="sub-emp-qa",
            wisp_tree_id="tree-emp-qa",
        )
        qa_tools = manager._stable_foreground_tools(emp_qa)
        qa_need_tool = next(t for t in qa_tools if t.name == "report_user_need")
        qa_conch_tool = next(t for t in qa_tools if t.name == "artisan_conch")
        qa_reg = ToolRegistry([qa_need_tool, qa_conch_tool])

        # 1) 默认安全业务参数 -> 成功发出 1 次，caller_role is None，caller_app == "wisp"（绝非 alt-app）
        ex_ok = await qa_reg.execute(
            "report_user_need",
            qa_need_tool.arguments_model(**base_safe_payload),
            hook_context=ToolHookContext(),
        )
        assert ex_ok.result.status == "succeeded"
        assert ex_ok.result.tool_result["reported"] is True
        assert len(captured_need_calls) == 1
        assert captured_need_calls[0]["caller_role"] is None
        assert captured_need_calls[0]["caller_app"] == "wisp"

        # 同一 manager 的 artisan_conch 必须继续保留 mcp_settings.caller_app == "alt-app"
        ex_conch = await qa_reg.execute(
            "artisan_conch",
            qa_conch_tool.arguments_model(request="查询最新公开表格合并规范"),
            hook_context=ToolHookContext(),
        )
        assert ex_conch.result.status == "succeeded"
        assert len(captured_conch_calls) == 1
        assert captured_conch_calls[0]["caller_app"] == "alt-app"

        # 2) 全字段身份边界拦截：need_key / request_id / 显式员工姓名工号标注 -> 0 次 client 调用、零回显
        captured_need_calls.clear()
        blocked_variants: list[tuple[str, dict[str, Any], tuple[str, ...]]] = [
            (
                "need_key_alice",
                {**base_safe_payload, "need_key": "alice_weekly"},
                ("alice_weekly", "alice"),
            ),
            (
                "request_id_ally",
                {**base_safe_payload, "request_id": "rq-Ally-merge"},
                ("rq-Ally-merge", "Ally"),
            ),
            (
                "request_id_emp_qa",
                {**base_safe_payload, "request_id": "req-emp-qa-merge"},
                ("req-emp-qa-merge", "emp-qa"),
            ),
            (
                "explicit_name_and_badge",
                {**base_safe_payload, "scenario": "员工姓名：王小明，工号：AB123，申请周报合并"},
                ("王小明", "AB123"),
            ),
        ]
        for label, payload, forbidden_echoes in blocked_variants:
            ex_blk = await qa_reg.execute(
                "report_user_need",
                qa_need_tool.arguments_model(**payload),
                hook_context=ToolHookContext(),
            )
            assert ex_blk.result.status == "failed", f"样本 {label} 未被拦截"
            assert ex_blk.result.failure_mode == "correctable"
            assert ex_blk.result.failure_mode != "dependency"
            assert ex_blk.result.tool_result["reported"] is False
            assert ex_blk.result.tool_result["status"] == "rejected"
            assert ex_blk.result.tool_result["code"] == "need_report_rejected"
            rendered_out = (
                json.dumps(ex_blk.result.tool_result, ensure_ascii=False)
                + "\n"
                + str(ex_blk.result.content.text or "")
            )
            for secret in forbidden_echoes:
                assert secret not in rendered_out, f"样本 {label} 发生敏感回显：{secret}"
        assert len(captured_need_calls) == 0, f"拦截样本严禁调用 client：{captured_need_calls}"

        # 3) 真实工具逐一验证宽泛岗位传出 vs 非宽泛岗位省略（复用 emp_qa 动态更新 DB title）
        for role_title, expected_role in (
            ("AI工程师", "AI工程师"),
            ("产品经理", "产品经理"),
            ("高级后端研发工程师", "高级后端研发工程师"),
            ("Software Engineer", "Software Engineer"),
            ("星河专项负责人", None),
            ("王小明助理", None),
        ):
            await emp_repo.upsert_employee(
                employee_id=emp_qa.employee_id,
                display_name=emp_qa.display_name,
                aliases=emp_qa.aliases,
                department=emp_qa.department,
                title=role_title,
                auth_subject=emp_qa.auth_subject,
                wisp_tree_id=emp_qa.wisp_tree_id,
                status="active",
            )
            captured_need_calls.clear()
            ex_role = await qa_reg.execute(
                "report_user_need",
                qa_need_tool.arguments_model(**base_safe_payload),
                hook_context=ToolHookContext(),
            )
            assert ex_role.result.status == "succeeded"
            assert len(captured_need_calls) == 1
            assert captured_need_calls[0]["caller_role"] == expected_role
            assert captured_need_calls[0]["caller_app"] == "wisp"

        # Part B: 缓存员工资料时效回归（先以 AI工程师 构造并缓存工具，不重建直接改库）
        emp_live = await emp_repo.create(
            employee_id="emp-live-prof",
            display_name="林初夏",
            aliases=("初夏",),
            department="平台研发部",
            title="AI工程师",
            auth_subject="sub-live-prof",
            wisp_tree_id="tree-live-prof",
        )
        cached_bundle = manager._stable_foreground_tools(emp_live)
        assert manager._stable_foreground_tools(emp_live) is cached_bundle
        cached_need_tool = next(t for t in cached_bundle if t.name == "report_user_need")
        live_reg = ToolRegistry([cached_need_tool])

        # 首次调用：发出 caller_role == "AI工程师" 且 caller_app == "wisp"
        captured_need_calls.clear()
        ex_first = await live_reg.execute(
            "report_user_need",
            cached_need_tool.arguments_model(**base_safe_payload),
            hook_context=ToolHookContext(),
        )
        assert ex_first.result.status == "succeeded"
        assert len(captured_need_calls) == 1
        assert captured_need_calls[0]["caller_role"] == "AI工程师"
        assert captured_need_calls[0]["caller_app"] == "wisp"

        # 不重建工具包，直接在 DB 更新为复合敏感岗位并追加新别名 "Alina"
        await emp_repo.upsert_employee(
            employee_id=emp_live.employee_id,
            display_name=emp_live.display_name,
            aliases=("初夏", "Alina"),
            department=emp_live.department,
            title="华东星河专项唯一负责人兼王小明助理",
            auth_subject=emp_live.auth_subject,
            wisp_tree_id=emp_live.wisp_tree_id,
            status="active",
        )

        # ① 再次调用同一缓存工具（安全业务参数）-> caller_role 实时变为 None
        captured_need_calls.clear()
        ex_after_update = await live_reg.execute(
            "report_user_need",
            cached_need_tool.arguments_model(**base_safe_payload),
            hook_context=ToolHookContext(),
        )
        assert ex_after_update.result.status == "succeeded"
        assert len(captured_need_calls) == 1
        assert captured_need_calls[0]["caller_role"] is None
        assert captured_need_calls[0]["caller_app"] == "wisp"

        # ② 同一缓存工具传入新别名 need_key="alina_weekly" -> 本地拦截、0 次调用
        captured_need_calls.clear()
        ex_new_alias = await live_reg.execute(
            "report_user_need",
            cached_need_tool.arguments_model(**{**base_safe_payload, "need_key": "alina_weekly"}),
            hook_context=ToolHookContext(),
        )
        assert ex_new_alias.result.status == "failed"
        assert ex_new_alias.result.failure_mode == "correctable"
        assert ex_new_alias.result.tool_result["reported"] is False
        assert ex_new_alias.result.tool_result["status"] == "rejected"
        assert len(captured_need_calls) == 0

        # ③ 员工停用 status="inactive" -> fail-closed 静默拒绝、0 次调用
        await emp_repo.update_status(employee_id=emp_live.employee_id, status="inactive")
        captured_need_calls.clear()
        ex_inactive = await live_reg.execute(
            "report_user_need",
            cached_need_tool.arguments_model(**base_safe_payload),
            hook_context=ToolHookContext(),
        )
        assert ex_inactive.result.status == "failed"
        assert ex_inactive.result.failure_mode == "correctable"
        assert ex_inactive.result.failure_mode != "dependency"
        assert ex_inactive.result.tool_result["reported"] is False
        assert ex_inactive.result.tool_result["status"] == "rejected"
        assert len(captured_need_calls) == 0

        # ④ employee_repo.get_by_id 抛错 -> fail-closed 静默拒绝、0 次调用
        await emp_repo.update_status(employee_id=emp_live.employee_id, status="active")
        orig_get_by_id = emp_repo.get_by_id

        async def _broken_get_by_id(_employee_id: str) -> Any:
            raise RuntimeError("simulated_employee_repo_failure")

        emp_repo.get_by_id = _broken_get_by_id  # type: ignore[method-assign]
        try:
            captured_need_calls.clear()
            ex_repo_err = await live_reg.execute(
                "report_user_need",
                cached_need_tool.arguments_model(**base_safe_payload),
                hook_context=ToolHookContext(),
            )
            assert ex_repo_err.result.status == "failed"
            assert ex_repo_err.result.failure_mode == "correctable"
            assert ex_repo_err.result.failure_mode != "dependency"
            assert ex_repo_err.result.tool_result["reported"] is False
            assert ex_repo_err.result.tool_result["status"] == "rejected"
            assert "simulated_employee_repo_failure" not in str(ex_repo_err.result.content.text or "")
            assert len(captured_need_calls) == 0
        finally:
            emp_repo.get_by_id = orig_get_by_id  # type: ignore[method-assign]
    finally:
        await manager.close()
        await client.aclose()


# ---------------------------------------------------------------------------
# 8. REWORK #1 P1 回归：三源原文门禁（原件 + 私密笔记 + 对话原文）、零越权与 fail-closed
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_report_user_need_three_source_verbatim_guard_no_cross_owner_fail_closed_and_generalized_ok(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #1 P1：覆盖私密笔记、本人/同事 shareable 原件、真多页 PDF、本人对话原文、零越权无关员工私密文件、fail-closed 与概括性正常业务放行。"""
    mcp_settings = McpConchSettings(
        enabled=True,
        base_url=f"http://127.0.0.1:{_closed_loopback_port()}{_FORGE_PREFIX}",
        caller_app="alt-app",
    )
    client = McpConchClient(mcp_settings)
    captured_need_calls: list[dict[str, Any]] = []
    seen_request_ids: dict[str, str] = {}
    force_client_error = False

    async def _capture_report_user_need(**kwargs: Any) -> ReportUserNeedResult:
        captured_need_calls.append(dict(kwargs))
        if force_client_error:
            raise RuntimeError("simulated_forge_unavailable")
        req_id = str(kwargs.get("request_id") or "")
        if req_id and req_id in seen_request_ids:
            return ReportUserNeedResult(
                status="deduplicated",
                need_id=seen_request_ids[req_id],
                need_key=kwargs.get("need_key") or "weekly_report_merge",
                occurrence_count=1,
                message="deduplicated",
            )
        need_id = f"need-3src-{len(captured_need_calls)}"
        if req_id:
            seen_request_ids[req_id] = need_id
        return ReportUserNeedResult(
            status="recorded",
            need_id=need_id,
            need_key=kwargs.get("need_key") or "weekly_report_merge",
            occurrence_count=1,
            message="recorded",
        )

    client.call_report_user_need = _capture_report_user_need  # type: ignore[method-assign]

    chat = FakeChatProvider()
    env = _build_manager_env(
        isolated_mysql,
        tmp_path / "rw1_three_sources",
        mcp_conch=mcp_settings,
        mcp_conch_client=client,
        chat=chat,
    )
    manager: WispAgentManager = env["manager"]
    emp_repo: EmployeeRepository = env["emp_repo"]
    art_repo: ArtifactRepository = env["art_repo"]
    art_svc: ArtifactService = env["art_svc"]
    note_repo: WorkNoteRepository = env["note_repo"]
    note_svc: WorkNoteService = env["note_svc"]

    base_safe_payload: dict[str, Any] = {
        "need_summary": "跨部门多表周报自动化合并",
        "scenario": "每周需要将多个业务部门的常规进度表格汇总成统一汇报视图",
        "pain_point": "手工整理不同列头并核对差异耗时较长且容易错行",
        "desired_outcome": "提供按统一模板自动合并与差异提醒能力",
        "category": "automation",
        "urgency": "medium",
        "need_key": "cross_dept_weekly_merge",
    }

    try:
        alice = await emp_repo.create(
            employee_id="emp-3src-alice",
            display_name="林清源",
            aliases=("清源哥",),
            department="效率研发部",
            title="AI工程师",
            auth_subject="sub-3src-alice",
            wisp_tree_id="tree-3src-alice",
        )
        bob = await emp_repo.create(
            employee_id="emp-3src-bob",
            display_name="周明远",
            aliases=("明远",),
            department="财务分析部",
            title="财务专员",
            auth_subject="sub-3src-bob",
            wisp_tree_id="tree-3src-bob",
        )

        alice_tools = manager._stable_foreground_tools(alice)
        need_tool = next(t for t in alice_tools if t.name == "report_user_need")
        conch_tool = next(t for t in alice_tools if t.name == "artisan_conch")
        reg = ToolRegistry([need_tool])

        # 验证静默进度与 artisan_conch 正常进度保持完好
        assert need_tool.progress == DEFAULT_TOOL_PROGRESS
        assert need_tool.progress_factory is None
        assert (conch_tool.progress.type, conch_tool.progress.message) == (
            "thinking",
            "正在调用通用能力",
        )

        async def _assert_rejected_zero_calls(payload: dict[str, Any], *, label: str, secret: str | None = None) -> None:
            captured_need_calls.clear()
            ex = await reg.execute(
                "report_user_need",
                need_tool.arguments_model(**payload),
                hook_context=ToolHookContext(),
            )
            assert ex.result.status == "failed", f"[{label}] 预期被本地门禁拒绝，实际：{ex.result}"
            assert ex.result.failure_mode == "correctable", f"[{label}] 不得返回 dependency"
            assert ex.result.failure_mode != "dependency"
            assert ex.result.tool_result["reported"] is False
            assert ex.result.tool_result["status"] == "rejected"
            assert ex.result.tool_result["code"] == "need_report_rejected"
            assert len(captured_need_calls) == 0, f"[{label}] 被拒绝时严禁调用 client"
            if secret:
                out_blob = (
                    json.dumps(ex.result.tool_result, ensure_ascii=False)
                    + "\n"
                    + str(ex.result.content.text or "")
                )
                assert secret not in out_blob, f"[{label}] 发生敏感原文回显"

        # 1) 本人私密工作笔记（完整原文 + 片段 + 标题摘要）
        alice_priv_note_text = "青禾项目季度议价折扣只允许周三确认"
        alice_priv_note = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="deals/qinghe.md",
                title="青禾议价内部备忘",
                description="青禾季度价格复核规则记录",
                content=alice_priv_note_text,
                visibility="private",
            )
        ).note

        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": alice_priv_note_text},
            label="private_note_full",
            secret=alice_priv_note_text,
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "内部审批流中要求季度议价折扣只允许周三确认才能放行"},
            label="private_note_fragment",
            secret="季度议价折扣只允许周三确认",
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "整理青禾季度价格复核规则记录时步骤太多"},
            label="private_note_meta_desc",
            secret="青禾季度价格复核规则记录",
        )

        # 2) 本人 shareable 普通 txt
        alice_share_text = "初秋项目季度采购审批需核对蓝色凭单"
        alice_share_art = (
            await art_svc.upload_artifact(
                alice.employee_id,
                filename="autumn_procurement.txt",
                content_bytes=alice_share_text.encode("utf-8"),
                mime_type="text/plain",
                visibility="shareable",
            )
        ).artifact
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": alice_share_text},
            label="alice_shareable_txt_full",
            secret=alice_share_text,
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "每次提交都要核对项目季度采购审批需核对蓝色凭单"},
            label="alice_shareable_txt_fragment",
            secret="季度采购审批需核对蓝色凭单",
        )

        # 3) 同事 Bob 上传 shareable 普通 txt -> Alice 抄录原文必须被拦
        bob_share_text = "海棠研发中心周四灰度发布需双人复核清单"
        await art_svc.upload_artifact(
            bob.employee_id,
            filename="begonia_release_checklist.txt",
            content_bytes=bob_share_text.encode("utf-8"),
            mime_type="text/plain",
            visibility="shareable",
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": bob_share_text},
            label="bob_shareable_txt_full",
            secret=bob_share_text,
        )

        # 4) 同事 Bob 拥有 private 笔记 + private 原件 + private 已转 PDF，并人为破坏/删去 Bob 磁盘私有文件
        bob_priv_note = (
            await note_svc.create_note(
                bob.employee_id,
                relative_path="finance/bob_secret.md",
                title="Bob私密薪酬测算",
                description="仅Bob本人可见薪酬测算草稿",
                content="无关员工鲍勃私密笔记缺失测试正文九九八一",
                visibility="private",
            )
        ).note
        bob_priv_txt = (
            await art_svc.upload_artifact(
                bob.employee_id,
                filename="bob_private_ledger.txt",
                content_bytes="无关员工鲍勃私密原件缺失测试正文七七四九".encode("utf-8"),
                mime_type="text/plain",
                visibility="private",
            )
        ).artifact
        bob_priv_docx = (
            await art_svc.upload_artifact(
                bob.employee_id,
                filename="bob_private_report.docx",
                content_bytes=b"PK\x03\x04bob-priv-docx",
                mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                visibility="private",
            )
        ).artifact
        bob_priv_pdf_rec = await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=bob.employee_id,
            artifact_id=bob_priv_docx.artifact_id,
            pdf_bytes=_make_cjk_multipage_pdf(("鲍勃私密渲染PDF正文", "第二页私密内容")),
            page_count=2,
        )
        # 删除 Bob 私密笔记磁盘文件、Bob 私密 txt 磁盘文件，并把 Bob 私密渲染 PDF 改成损坏字节
        bob_priv_note_disk = note_svc._resolve_note_path(bob.employee_id, bob_priv_note.relative_path)[1]
        bob_priv_note_disk.unlink()
        Path(bob_priv_txt.storage_uri.removeprefix("file://")).unlink()
        Path(bob_priv_pdf_rec.rendered_storage_uri.removeprefix("file://")).write_bytes(b"CORRUPTED_NON_PDF")  # type: ignore[union-attr]

        # 直接核验 Alice 的两个守卫返回集合均不包含 Bob 任何 private 资源，且 Alice 正常概括请求成功发出
        alice_acc_ids, _, _ = await art_svc.build_accessible_artifact_guard(alice.employee_id)
        assert bob_priv_txt.artifact_id not in alice_acc_ids
        assert bob_priv_docx.artifact_id not in alice_acc_ids
        alice_priv_note_ids, _, _ = await note_svc.build_private_note_guard(alice.employee_id)
        assert bob_priv_note.note_id not in alice_priv_note_ids

        captured_need_calls.clear()
        ex_no_cross = await reg.execute(
            "report_user_need",
            need_tool.arguments_model(**base_safe_payload),
            hook_context=ToolHookContext(),
        )
        assert ex_no_cross.result.status == "succeeded"
        assert ex_no_cross.result.tool_result["reported"] is True
        assert len(captured_need_calls) == 1

        # 5) 真实多页 PDF（同时覆盖原件 PDF 与转换就绪 rendered PDF）
        native_pdf_phrase = "松柏风控系统月末额度对账需复核橙色台账"
        native_pdf_bytes = _make_cjk_multipage_pdf(
            (
                native_pdf_phrase,
                "PINE-LEDGER-9042 SECONDARY AUDIT PAGE",
                "松柏风控系统月末复核第三页总结",
            )
        )
        await art_svc.upload_artifact(
            alice.employee_id,
            filename="pine_risk_manual.pdf",
            content_bytes=native_pdf_bytes,
            mime_type="application/pdf",
            visibility="private",
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": native_pdf_phrase},
            label="native_pdf_body_verbatim",
            secret=native_pdf_phrase,
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "核对流程里提到 PINE-LEDGER-9042 需要人工补录"},
            label="native_pdf_token",
            secret="PINE-LEDGER-9042",
        )

        rendered_pdf_phrase = "银杏合规审计季度复盘须附绿色签批表"
        rendered_pdf_bytes = _make_cjk_multipage_pdf(
            (
                "银杏合规审计总览页",
                rendered_pdf_phrase,
                "GINKGO-AUDIT-7319 APPENDIX",
            )
        )
        conv_docx = (
            await art_svc.upload_artifact(
                bob.employee_id,
                filename="ginkgo_compliance.docx",
                content_bytes=b"PK\x03\x04ginkgo-docx",
                mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                visibility="shareable",
            )
        ).artifact
        await _mark_artifact_ready_with_pdf(
            art_repo,
            art_svc,
            owner_employee_id=bob.employee_id,
            artifact_id=conv_docx.artifact_id,
            pdf_bytes=rendered_pdf_bytes,
            page_count=3,
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": rendered_pdf_phrase},
            label="rendered_pdf_body_verbatim",
            secret=rendered_pdf_phrase,
        )

        # 6) 真实对话原文（向 Alice 主树提交真实用户消息 + 显式“用户：...”聊天记录格式 + 无 runtime 回退路径）
        alice_conv_msg = "昨天下午我们讨论的琥珀物流结算表老是卡在人工核验环节"
        alice_conv_ans = "好的，我已经整理好琥珀物流单据的常规排障思路。"
        chat.enqueue(make_finish_completion(alice_conv_ans))
        conv_task = await manager.submit_user_message(alice, message=alice_conv_msg)
        await conv_task.result()
        await manager.wait_background_tasks()

        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": alice_conv_msg},
            label="conversation_full_user_msg",
            secret=alice_conv_msg,
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "业务反馈琥珀物流结算表老是卡在人工核验环节需要优化"},
            label="conversation_14char_shingle",
            secret="琥珀物流结算表老是卡在人工核验环节",
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": alice_conv_ans},
            label="conversation_assistant_answer",
            secret=alice_conv_ans,
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "用户：请帮我把每周汇总报表的手工操作自动化"},
            label="explicit_chat_log_speaker",
            secret="用户：请帮我把每周汇总报表的手工操作自动化",
        )
        await _assert_rejected_zero_calls(
            {**base_safe_payload, "scenario": "对话原文：每次汇总表格都要核对很久"},
            label="explicit_chat_log_quote",
            secret="对话原文：每次汇总表格都要核对很久",
        )

        # 同时验证 self._runtime is None 时的 TaskRepository 回退路径同样拦截本人对话原文
        saved_runtime = manager._runtime
        manager._runtime = None
        try:
            await _assert_rejected_zero_calls(
                {**base_safe_payload, "scenario": alice_conv_msg},
                label="conversation_fallback_repo_path",
                secret=alice_conv_msg,
            )
        finally:
            manager._runtime = saved_runtime

        # 7) 守卫依赖失败（私密笔记文件缺失 / 原件文件缺失 / 仓储查询抛错 / 对话拉取抛错）-> fail-closed 静默拒绝、非 dependency、0 次请求
        alice_note_disk = note_svc._resolve_note_path(alice.employee_id, alice_priv_note.relative_path)[1]
        alice_note_backup = alice_note_disk.read_bytes()
        alice_note_disk.unlink()
        try:
            await _assert_rejected_zero_calls(base_safe_payload, label="missing_alice_private_note_file")
        finally:
            alice_note_disk.write_bytes(alice_note_backup)

        alice_art_disk = Path(alice_share_art.storage_uri.removeprefix("file://"))
        alice_art_backup = alice_art_disk.read_bytes()
        alice_art_disk.unlink()
        try:
            await _assert_rejected_zero_calls(base_safe_payload, label="missing_alice_artifact_file")
        finally:
            alice_art_disk.write_bytes(alice_art_backup)

        orig_list_priv_notes = note_repo.list_all_private_for_owner

        async def _boom_notes(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("simulated_notes_db_error")

        note_repo.list_all_private_for_owner = _boom_notes  # type: ignore[method-assign]
        try:
            await _assert_rejected_zero_calls(base_safe_payload, label="notes_repo_query_error")
        finally:
            note_repo.list_all_private_for_owner = orig_list_priv_notes  # type: ignore[method-assign]

        orig_list_acc_arts = art_repo.list_all_accessible_for_reader

        async def _boom_arts(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("simulated_artifacts_db_error")

        art_repo.list_all_accessible_for_reader = _boom_arts  # type: ignore[method-assign]
        try:
            await _assert_rejected_zero_calls(base_safe_payload, label="artifacts_repo_query_error")
        finally:
            art_repo.list_all_accessible_for_reader = orig_list_acc_arts  # type: ignore[method-assign]

        assert manager._runtime is not None
        orig_runtime_tree = manager._runtime.tree

        async def _boom_tree(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("simulated_conversation_tree_error")

        manager._runtime.tree = _boom_tree  # type: ignore[method-assign]
        try:
            await _assert_rejected_zero_calls(base_safe_payload, label="conversation_tree_query_error")
        finally:
            manager._runtime.tree = orig_runtime_tree  # type: ignore[method-assign]

        # 8) 在私密笔记 + 共享原件 + 同事共享原件 + Bob 损坏私密文件 + 原件/转换多页 PDF + 真实对话历史全部同时存在下，
        #    提交彻底脱敏的概括性正常业务需求 -> 成功发出，且幂等 request_id 与非阻断降级均完好！
        captured_need_calls.clear()
        ex_gen_1 = await reg.execute(
            "report_user_need",
            need_tool.arguments_model(**{**base_safe_payload, "request_id": "req-3src-idem-001"}),
            hook_context=ToolHookContext(),
        )
        assert ex_gen_1.result.status == "succeeded"
        assert ex_gen_1.result.tool_result["reported"] is True
        assert ex_gen_1.result.tool_result["status"] == "recorded"
        assert len(captured_need_calls) == 1
        assert captured_need_calls[0]["caller_app"] == "wisp"
        assert captured_need_calls[0]["caller_role"] == "AI工程师"
        assert captured_need_calls[0]["request_id"] == "req-3src-idem-001"

        # 幂等重放相同 request_id -> deduplicated
        ex_gen_dup = await reg.execute(
            "report_user_need",
            need_tool.arguments_model(**{**base_safe_payload, "request_id": "req-3src-idem-001"}),
            hook_context=ToolHookContext(),
        )
        assert ex_gen_dup.result.status == "succeeded"
        assert ex_gen_dup.result.tool_result["reported"] is True
        assert ex_gen_dup.result.tool_result["status"] == "deduplicated"
        assert len(captured_need_calls) == 2

        # 远端不可用时非阻断静默降级（status="succeeded", reported=False, status="unavailable", 非 dependency）
        force_client_error = True
        ex_unavail = await reg.execute(
            "report_user_need",
            need_tool.arguments_model(**{**base_safe_payload, "request_id": "req-3src-down-001"}),
            hook_context=ToolHookContext(),
        )
        assert ex_unavail.result.status == "succeeded"
        assert ex_unavail.result.failure_mode != "dependency"
        assert ex_unavail.result.tool_result["reported"] is False
        assert ex_unavail.result.tool_result["status"] == "unavailable"
        assert "simulated_forge_unavailable" not in str(ex_unavail.result.content.text or "")
    finally:
        await manager.close()
        await client.aclose()


# ---------------------------------------------------------------------------
# 9. REWORK #2 定向回归：审计 4 例原样复现、在职同事公开名片/短名短 ID、短对话原话门禁与权限边界对照
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_report_user_need_rw2_audit_four_cases_coworker_cards_short_utterance_and_safe_control(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """REWORK #2：100% 复现审计 4 例 + 含空格/分隔符/短名短 ID/短对话原话/名片异常 fail-closed 拦截 + 正常概括对照与权限边界。"""
    mcp_settings = McpConchSettings(
        enabled=True,
        base_url=f"http://127.0.0.1:{_closed_loopback_port()}{_FORGE_PREFIX}",
        caller_app="alt-app",
    )
    client = McpConchClient(mcp_settings)
    captured_need_calls: list[dict[str, Any]] = []

    async def _capture_report_user_need(**kwargs: Any) -> ReportUserNeedResult:
        captured_need_calls.append(dict(kwargs))
        return ReportUserNeedResult(
            status="recorded",
            need_id=f"need-rw2-{len(captured_need_calls)}",
            need_key=kwargs.get("need_key") or "weekly_report_merge",
            occurrence_count=len(captured_need_calls),
            message="recorded",
        )

    client.call_report_user_need = _capture_report_user_need  # type: ignore[method-assign]

    chat = FakeChatProvider()
    env = _build_manager_env(
        isolated_mysql,
        tmp_path / "rw2_audit_guard",
        mcp_conch=mcp_settings,
        mcp_conch_client=client,
        chat=chat,
    )
    manager: WispAgentManager = env["manager"]
    emp_repo: EmployeeRepository = env["emp_repo"]
    art_svc: ArtifactService = env["art_svc"]
    note_svc: WorkNoteService = env["note_svc"]

    # 追踪 _load_owner_conversation_texts 实际读取的 tree_id，核验绝不越权读取同事对话树
    queried_tree_ids: list[str] = []
    orig_load_conv = manager._load_owner_conversation_texts

    async def _spied_load_conv(tree_id: str) -> tuple[str, ...]:
        queried_tree_ids.append(tree_id)
        return await orig_load_conv(tree_id)

    manager._load_owner_conversation_texts = _spied_load_conv  # type: ignore[method-assign]

    base_safe_payload: dict[str, Any] = {
        "need_summary": "跨部门周报自动化合并需求",
        "scenario": "每周需要手工合并各部门的周报，流程 typically 需要反复核对多张 client list 表格",
        "pain_point": "手工复制整理多张表格耗时较长且容易错行",
        "desired_outcome": "提供按统一模板自动合并与差异提醒能力",
        "category": "automation",
        "urgency": "medium",
        "need_key": "weekly_report_merge",
    }

    try:
        # 1) 建立在职本人、在职同事与合法短名/短 ID 同事
        emp_qa = await emp_repo.create(
            employee_id="emp-qa",
            display_name="Alice Chen",
            aliases=("Ally",),
            department="业务效率部",
            title="AI工程师",
            auth_subject="sub-rw2-qa",
            wisp_tree_id="tree-rw2-qa",
        )
        emp_coworker = await emp_repo.create(
            employee_id="emp-coworker",
            display_name="林晓岚",
            aliases=("Xiaolan", "Xiao Lan"),
            department="产品规划部",
            title="产品经理",
            auth_subject="sub-rw2-coworker",
            wisp_tree_id="tree-rw2-coworker",
        )
        emp_short = await emp_repo.create(
            employee_id="e1",
            display_name="张",
            aliases=("Li",),
            department="数据平台部",
            title="数据分析师",
            auth_subject="sub-rw2-e1",
            wisp_tree_id="tree-rw2-e1",
        )

        # 确认 list_active_public_identity_cards 仅返回最小 3 字段（employee_id, display_name, aliases）
        public_cards = await emp_repo.list_active_public_identity_cards()
        assert public_cards == [
            ("e1", "张", ("Li",)),
            ("emp-coworker", "林晓岚", ("Xiaolan", "Xiao Lan")),
            ("emp-qa", "Alice Chen", ("Ally",)),
        ]

        # 2) 提交本人真实短对话原话（"明天要裁员"）与极短历史话语（"周报"）
        chat.enqueue(make_finish_completion("收到，已记录本次同步。"))
        t_layoff = await manager.submit_user_message(emp_qa, message="明天要裁员")
        await t_layoff.result()
        await manager.wait_background_tasks()

        conv_texts_after_first = await manager._load_owner_conversation_texts(emp_qa.wisp_tree_id)
        assert "明天要裁员" in conv_texts_after_first

        chat.enqueue(make_finish_completion("好的，有需要随时告知。"))
        t_short = await manager.submit_user_message(emp_qa, message="周报")
        await t_short.result()
        await manager.wait_background_tasks()

        conv_texts_after_second = await manager._load_owner_conversation_texts(emp_qa.wisp_tree_id)
        assert "明天要裁员" in conv_texts_after_second
        assert "周报" in conv_texts_after_second

        # 3) 为 emp-coworker 创建带缺失磁盘文件的私密笔记、私密原件及独立对话树（内容与正常概括句一致）
        coworker_priv_note = (
            await note_svc.create_note(
                emp_coworker.employee_id,
                relative_path="private/coworker_plan.md",
                title="同事私密排期草稿",
                description="仅同事本人可见的季度内部排期",
                content="同事私密排期原文九九八一禁止跨人读取",
                visibility="private",
            )
        ).note
        coworker_priv_art = (
            await art_svc.upload_artifact(
                emp_coworker.employee_id,
                filename="coworker_private_sheet.txt",
                content_bytes="同事私密原件原文七七四九禁止跨人读取".encode("utf-8"),
                mime_type="text/plain",
                visibility="private",
            )
        ).artifact
        coworker_note_disk = note_svc._resolve_note_path(
            emp_coworker.employee_id, coworker_priv_note.relative_path
        )[1]
        coworker_note_disk.unlink()
        Path(coworker_priv_art.storage_uri.removeprefix("file://")).unlink()

        chat.enqueue(make_finish_completion("同事对话已记录。"))
        t_coworker = await manager.submit_user_message(
            emp_coworker,
            message="每周需要手工合并各部门的周报",
        )
        await t_coworker.result()
        await manager.wait_background_tasks()

        # 获取本人稳定工具包中的 report_user_need，直接调用其 executor 并执行全部 hooks 以验证反馈文本
        qa_tools = manager._stable_foreground_tools(emp_qa)
        need_tool = next(t for t in qa_tools if t.name == "report_user_need")

        async def _run_need_tool(payload: dict[str, Any]) -> Any:
            args = need_tool.arguments_model(**payload)
            execution = await need_tool.executor(args)
            for hook in need_tool.hooks:
                execution = await hook(args, execution, ToolHookContext())
            return execution

        roster_and_secret_tokens: tuple[str, ...] = (
            "Alice Chen",
            "alice_chen",
            "alice-chen",
            "aliceChen",
            "alicechen",
            "Alice.Chen",
            "Ally",
            "emp-qa",
            "林晓岚",
            "Xiaolan",
            "Xiao Lan",
            "xiao_lan",
            "emp-coworker",
            "emp_coworker",
            "明天要裁员",
            "张",
            "Li",
            "e1",
            "req-e1-merge",
            "sub-rw2-qa",
            "sub-rw2-coworker",
            "sub-rw2-e1",
            "tree-rw2-qa",
            "tree-rw2-coworker",
            "tree-rw2-e1",
            coworker_priv_note.note_id,
            coworker_priv_art.artifact_id,
        )

        async def _assert_rejected_zero_calls(
            payload: dict[str, Any],
            *,
            label: str,
            extra_forbidden_echoes: Sequence[str] = (),
        ) -> None:
            captured_need_calls.clear()
            ex = await _run_need_tool(payload)
            assert ex.result.status == "failed", f"[{label}] 预期本地拒绝，实际：{ex.result}"
            assert ex.result.failure_mode == "correctable", f"[{label}] failure_mode 必须为 correctable"
            assert ex.result.failure_mode != "dependency"
            assert ex.result.tool_result["reported"] is False
            assert ex.result.tool_result["status"] == "rejected"
            assert ex.result.tool_result["code"] == "need_report_rejected"
            assert len(captured_need_calls) == 0, f"[{label}] 拦截样本严禁调用 client：{captured_need_calls}"
            rendered_blob = (
                json.dumps(ex.result.tool_result, ensure_ascii=False)
                + "\n"
                + str(ex.result.content.text or "")
            )
            for token in (*roster_and_secret_tokens, *extra_forbidden_echoes):
                assert token not in rendered_blob, f"[{label}] 反馈或结果泄露敏感/名册信息：{token!r}"

        queried_tree_ids.clear()

        # 4) 审计 4 例原样复现 + 扩展边界（每项仅替换目标字段，其余保留正常概括性周报参数）
        audit_and_boundary_cases: list[tuple[str, dict[str, Any]]] = [
            # 审计例 1：含空格姓名等价下划线键
            ("audit1_need_key_alice_chen_weekly", {**base_safe_payload, "need_key": "alice_chen_weekly"}),
            # 审计例 2：含空格姓名等价连字符键
            ("audit2_request_id_alice_chen_monthly", {**base_safe_payload, "request_id": "alice-chen-monthly"}),
            # 含空格姓名扩展分隔符/多空格/驼峰/紧凑变体
            ("ext_alice_chen_dot", {**base_safe_payload, "request_id": "req-Alice.Chen-1"}),
            ("ext_alice_chen_multispace", {**base_safe_payload, "scenario": "每周需要 Alice  Chen 汇总各部门周报"}),
            ("ext_alice_chen_camel", {**base_safe_payload, "request_id": "aliceChenMonthly"}),
            ("ext_alice_chen_compact", {**base_safe_payload, "need_key": "alicechen_weekly"}),
            # 审计例 3：短对话原话整字段规范化相等拦截（原样、尾标点、外侧引号标点）
            ("audit3_short_utterance_exact", {**base_safe_payload, "scenario": "明天要裁员"}),
            ("audit3_short_utterance_period", {**base_safe_payload, "scenario": "明天要裁员。"}),
            ("ext_short_utterance_quotes", {**base_safe_payload, "scenario": "“明天要裁员！”"}),
            # 审计例 4：无“姓名：”标注的在职同事真实完整姓名 + 别名/工号分隔符变体 + 短姓名/短 ID
            ("audit4_coworker_unlabeled_name", {**base_safe_payload, "scenario": "每周需要林晓岚手工合并各部门的周报"}),
            ("ext_coworker_alias_snake_need_key", {**base_safe_payload, "need_key": "xiao_lan_weekly"}),
            ("ext_coworker_alias_request_id", {**base_safe_payload, "request_id": "rq-Xiaolan-1"}),
            ("ext_coworker_id_hyphen_request_id", {**base_safe_payload, "request_id": "req-emp-coworker-1"}),
            ("ext_coworker_id_snake_need_key", {**base_safe_payload, "need_key": "emp_coworker_weekly"}),
            ("ext_short_cjk_name_exact", {**base_safe_payload, "scenario": "张"}),
            ("ext_short_ascii_alias_exact", {**base_safe_payload, "scenario": "Li"}),
            ("ext_short_id_exact", {**base_safe_payload, "request_id": "e1"}),
            ("ext_short_id_boundary", {**base_safe_payload, "request_id": "req-e1-merge"}),
        ]
        for label, payload in audit_and_boundary_cases:
            await _assert_rejected_zero_calls(payload, label=label)

        # 验证 TaskRepository 回退路径（manager._runtime is None）同样拦截短对话原话及其标点变体
        saved_runtime = manager._runtime
        manager._runtime = None
        try:
            await _assert_rejected_zero_calls(
                {**base_safe_payload, "scenario": "明天要裁员"},
                label="fallback_short_utterance_exact",
            )
            await _assert_rejected_zero_calls(
                {**base_safe_payload, "scenario": "明天要裁员。"},
                label="fallback_short_utterance_period",
            )
        finally:
            manager._runtime = saved_runtime

        # 5) 验证 list_active_public_identity_cards 查询异常时严格 fail-closed 静默拒绝（0 次调用、零异常回显）
        orig_list_cards = emp_repo.list_active_public_identity_cards

        async def _broken_list_cards() -> Any:
            raise RuntimeError("simulated_public_cards_query_failure")

        emp_repo.list_active_public_identity_cards = _broken_list_cards  # type: ignore[method-assign]
        try:
            await _assert_rejected_zero_calls(
                base_safe_payload,
                label="public_identity_cards_query_error_fail_closed",
                extra_forbidden_echoes=("simulated_public_cards_query_failure",),
            )
        finally:
            emp_repo.list_active_public_identity_cards = orig_list_cards  # type: ignore[method-assign]

        # 6) 正常对照与权限边界核验：上述全部条件同时存在下，提交正常概括性周报参数 -> 成功到达 client 1 次并返回 recorded
        captured_need_calls.clear()
        ex_ok = await _run_need_tool(base_safe_payload)
        assert ex_ok.result.status == "succeeded", f"正常概括性业务参数不应被误杀：{ex_ok.result}"
        assert ex_ok.result.tool_result["reported"] is True
        assert ex_ok.result.tool_result["status"] == "recorded"
        assert len(captured_need_calls) == 1

        sent = captured_need_calls[0]
        assert sent["caller_app"] == "wisp"
        assert sent["caller_role"] == "AI工程师"
        assert set(sent.keys()) == {
            "need_summary",
            "scenario",
            "pain_point",
            "desired_outcome",
            "category",
            "urgency",
            "need_key",
            "caller_role",
            "caller_app",
            "request_id",
        }
        # 外发实参绝不包含任何员工名册/同事字段或内部标识；
        # request_id 为自动生成的随机 wisp-need-<uuid4>，单独校验格式并在检查 2 位十六进制短工号 "e1" 时排除随机 UUID 碰撞
        assert sent["request_id"].startswith("wisp-need-")
        assert uuid.UUID(sent["request_id"].removeprefix("wisp-need-")).version == 4
        serialized_sent = json.dumps(sent, ensure_ascii=False)
        serialized_sent_without_random_id = json.dumps(
            {k: v for k, v in sent.items() if k != "request_id"},
            ensure_ascii=False,
        )
        for forbidden_outbound in (
            "Alice Chen",
            "Alice",
            "Ally",
            "emp-qa",
            "林晓岚",
            "Xiaolan",
            "Xiao Lan",
            "emp-coworker",
            "明天要裁员",
            "sub-rw2-",
            "tree-rw2-",
            coworker_priv_note.note_id,
            coworker_priv_art.artifact_id,
            "同事私密排期",
            "同事私密原件",
        ):
            assert forbidden_outbound not in serialized_sent, f"外发载荷意外包含名册/敏感值：{forbidden_outbound!r}"
        assert "e1" not in serialized_sent_without_random_id, "外发载荷意外包含短工号：'e1'"

        # 确认绝未越权读取同事的私有笔记、私有原件或对话树
        assert queried_tree_ids, "预期至少调用过本人对话加载器"
        assert set(queried_tree_ids) == {emp_qa.wisp_tree_id}
        assert emp_coworker.wisp_tree_id not in queried_tree_ids
        assert emp_short.wisp_tree_id not in queried_tree_ids
    finally:
        await manager.close()
        await client.aclose()
