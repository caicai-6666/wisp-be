"""T-038 v2 回归测试：2 原子文件信号 WispFinishTaskTool、安全下载预览、前台语音管文件/笔记、神经互联 SSE 与操作回执闭环。"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pytest
from agent_core import ToolRegistry
from agent_core.core.tool.hooks import ToolHookContext
from agent_core.core.tool.progress import DEFAULT_TOOL_PROGRESS
from httpx import ASGITransport, AsyncClient
from presence import Turn
from pydantic import ValidationError

from app.agent.wisp.tool import (
    WispFinishTaskArguments,
    build_foreground_wisp_tools,
    build_wisp_finish_task_tool,
)
from app.config import Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.voice import VoiceSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.employee import EmployeeRepository
from app.router.events import _client_events_generator
from app.service.auth import RedisSessionStore
from app.service.client_events import ClientEventHub
from app.service.voice import WispVoiceHandler
from app.tool.common import validate_tool_schemas
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_API = "/artisan-engine/wisp/api"
_SECRET = "t038-v2-voice-surfaces-secret-32b"


class _FakeWriter:
    def __init__(self, msg_id: str, spoken: list[tuple[str, str]]) -> None:
        self.message_id = msg_id
        self._spoken = spoken
        self._buf: list[str] = []
        self.retired = False
        self.done_event = asyncio.Event()

    def add(self, text: str) -> None:
        if text:
            self._buf.append(text)

    def done(self) -> None:
        if not self.retired:
            self._spoken.append((self.message_id, "".join(self._buf)))
        self.done_event.set()

    def retire(self) -> None:
        self.retired = True
        self.done_event.set()

    def __enter__(self) -> _FakeWriter:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None:
            self.retire()
        else:
            self.done()


class _FakeVoiceSession:
    def __init__(self) -> None:
        self.spoken: list[tuple[str, str]] = []
        self.writers: list[_FakeWriter] = []
        self.why: str | None = None
        self.ended = asyncio.Event()
        self._seq = 0

    def open_message(self, message_id: str | None = None) -> _FakeWriter:
        self._seq += 1
        writer = _FakeWriter(message_id or f"msg-{self._seq}", self.spoken)
        self.writers.append(writer)
        return writer


class _FakeRequest:
    def __init__(self) -> None:
        self.disconnected = False

    async def is_disconnected(self) -> bool:
        return self.disconnected


def _parse_sse_events(raw_sse: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    cur_event = "message"
    data_lines: list[str] = []
    for line in raw_sse.splitlines():
        if not line.strip():
            if data_lines:
                raw = "\n".join(data_lines)
                try:
                    payload = json.loads(raw)
                except ValueError:
                    payload = {"raw": raw}
                events.append((cur_event, payload))
            cur_event = "message"
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("event:"):
            cur_event = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    if data_lines:
        raw = "\n".join(data_lines)
        try:
            payload = json.loads(raw)
        except ValueError:
            payload = {"raw": raw}
        events.append((cur_event, payload))
    return events


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
    *,
    proactive: bool = True,
    cooldown: int = 0,
) -> Settings:
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
        redis=redis.settings,
        auth=AuthSettings(session_ttl_seconds=604800),
        wisp=WispPolicySettings(
            max_hops=3,
            guidance_max_active=5,
            voice_proactive_enabled=proactive,
            voice_cooldown_seconds=cooldown,
        ),
        hy_memory=HyMemorySettings(
            storage_dir=tmp_path / "hm",
            llm_base_url="http://127.0.0.1:9999",
            llm_model="fake-hm-llm",
            embedding_base_url="http://127.0.0.1:9998",
            embedding_model="fake-hm-emb",
            embedding_dims=64,
        ),
        llm=LLMSettings(),
        voice=VoiceSettings(enabled=False),
    )


def _make_finish_completion_with_action(content: str, ui_action: dict[str, Any] | None) -> dict[str, Any]:
    args: dict[str, Any] = {"content": content}
    if ui_action is not None:
        args["ui_action"] = ui_action
    return make_tool_call_completion("finish_task", args)


async def _issue_token(redis: RedisResource, emp: Any) -> str:
    store = RedisSessionStore(redis, ttl_seconds=604800)
    token, *_ = await store.create(
        employee_id=emp.employee_id, auth_subject=emp.auth_subject, provider="web_pin"
    )
    return token


@pytest.mark.asyncio
async def test_finish_task_two_file_signals_guards_and_inbox_no_ghost(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """校验 content 首字段、25 工具无重名、仅 2 文件信号、移除 3 旧信号与 default_visibility 入参、富化 URL、越权/后台拒绝与 inbox 零幽灵卡。"""
    schema = WispFinishTaskArguments.model_json_schema()
    assert next(iter(schema["properties"].keys())) == "content"
    assert set(schema["$defs"].keys()) == {"RequestUploadUiAction", "ShowArtifactUiAction"}
    assert "default_visibility" not in schema["$defs"]["RequestUploadUiAction"]["properties"]

    # 已移除的 3 类旧信号及 default_visibility 入参必须严格验证失败。
    for rejected_action in (
        {"type": "request_upload", "title": "上传", "default_visibility": "shareable"},
        {"type": "show_work_note", "note_id": "00000000-0000-4000-8000-000000000001"},
        {"type": "confirm_relay", "relay_id": "00000000-0000-4000-8000-000000000001"},
        {"type": "pick_colleague", "result_id": "emp-query:1"},
    ):
        with pytest.raises(ValidationError):
            WispFinishTaskArguments(content="测试", ui_action=rejected_action)  # type: ignore[arg-type]

    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    async with app.router.lifespan_context(app):
        emp_repo: EmployeeRepository = app.state.employee_repo
        art_svc = app.state.artifact_service
        manager = app.state.agent_manager
        hub: ClientEventHub = app.state.client_event_hub

        alice = await emp_repo.create(
            employee_id="emp-t38-a", display_name="林小满", auth_subject="sub-t38a", wisp_tree_id="tree-t38a", department="产品部", title="经理"
        )
        bob = await emp_repo.create(
            employee_id="emp-t38-b", display_name="周明远", auth_subject="sub-t38b", wisp_tree_id="tree-t38b", department="研发部", title="负责人"
        )

        # 主视图严格 30 工具（29 静态 + 1 动态 read_inbox_messages，零重复 finish_task）。
        chat.enqueue(make_finish_completion("你好"))
        t0 = await manager.submit_user_message(alice, message="打个招呼")
        await t0.result()
        sent_tools = chat.calls[-1]["tools"]
        names = [t["function"]["name"] for t in sent_tools]
        assert len(names) == 30 and len(set(names)) == 30 and names.count("finish_task") == 1
        assert "manage_my_artifact" in names
        assert "view_artifact_pdf" in names
        static_tools = manager._stable_foreground_tools(alice)
        assert len(static_tools) == 29
        validate_tool_schemas(list(static_tools))
        finish_reg = {t.name: t for t in static_tools}["finish_task"]
        assert finish_reg.progress == DEFAULT_TOOL_PROGRESS
        assert finish_reg.read_pools == ()
        assert isinstance(finish_reg.retry_guidance, str) and finish_reg.retry_guidance.strip()

        a_art = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="plan.txt", content_bytes="计划正文".encode("utf-8"), visibility="private"
            )
        ).artifact
        b_pub_art = (
            await art_svc.upload_artifact(
                bob.employee_id, filename="public.pdf", content_bytes=b"%PDF-1.4\n", mime_type="application/pdf", visibility="shareable"
            )
        ).artifact
        b_priv_art = (
            await art_svc.upload_artifact(
                bob.employee_id, filename="secret.txt", content_bytes="乙私密".encode("utf-8"), visibility="private"
            )
        ).artifact
        deleted_art = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="old.txt", content_bytes="旧文件".encode("utf-8"), visibility="private"
            )
        ).artifact
        await art_svc.delete_artifact(alice.employee_id, artifact_id=deleted_art.artifact_id)

        async with hub.subscribe(alice.employee_id) as sub:
            tool = build_wisp_finish_task_tool(
                owner_employee_id=alice.employee_id,
                employee_repo=emp_repo,
                artifact_service=art_svc,
                client_event_hub=hub,
                path_prefix=_API,
            )
            reg = ToolRegistry([tool])

            # 1. request_upload 富化固定 default_visibility=private 且 accept_types 去重。
            ex_up = await reg.execute(
                "finish_task",
                reg.entries["finish_task"].arguments_model(
                    content="请上传报价单。",
                    ui_action={"type": "request_upload", "title": "请传报价单", "hint": "PDF 优先", "accept_types": ["pdf", "pdf"]},
                ),
                hook_context=ToolHookContext(),
            )
            assert ex_up.result.status == "succeeded" and ex_up.after_commit is not None
            assert sub.queue.empty()
            ex_up.after_commit()
            en1, ep1 = sub.queue.get_nowait()
            assert en1 == "ui.surface" and ep1["kind"] == "request_upload"
            assert ep1["payload"]["default_visibility"] == "private"
            assert ep1["payload"]["accept_types"] == ["pdf"]

            # 2. show_artifact 本人件与同事公开件均富化 download_url / preview_url；新卡覆盖旧卡。
            for target_art, expected_owner in ((a_art, True), (b_pub_art, False)):
                ex_show = await reg.execute(
                    "finish_task",
                    reg.entries["finish_task"].arguments_model(
                        content="请看这个文件。",
                        ui_action={"type": "show_artifact", "artifact_id": target_art.artifact_id, "focus_note": "看要点"},
                    ),
                    hook_context=ToolHookContext(),
                )
                assert ex_show.result.status == "succeeded" and ex_show.after_commit is not None
                ex_show.after_commit()
                en, ep = sub.queue.get_nowait()
                assert en == "ui.surface" and ep["kind"] == "show_artifact"
                expected_dl = f"{_API}/artifacts/{target_art.artifact_id}/download"
                assert ep["payload"]["download_url"] == expected_dl
                assert ep["payload"]["preview_url"] == f"{expected_dl}?disposition=inline"
                assert ep["payload"]["is_owner"] is expected_owner

            assert hub.get_surface_for_owner(alice.employee_id, ep1["surface_id"]).status == "superseded"

            # 3. 他人隐藏原件 / 已删除原件拒绝（correctable + ToolGuidance），零 ui.surface 推送。
            for raw_bad in (
                {"type": "show_artifact", "artifact_id": b_priv_art.artifact_id},
                {"type": "show_artifact", "artifact_id": deleted_art.artifact_id},
            ):
                ex_bad = await reg.execute(
                    "finish_task",
                    reg.entries["finish_task"].arguments_model(content="尝试。", ui_action=raw_bad),
                    hook_context=ToolHookContext(),
                )
                assert ex_bad.result.status == "failed"
                assert ex_bad.result.failure_mode == "correctable"
                assert len(ex_bad.result.system_guidence) == 1
                assert ex_bad.after_commit is None
                assert sub.queue.empty()

            # 4. source="business" 传非空 ui_action 必须被拒绝。
            chat.enqueue(
                _make_finish_completion_with_action(
                    "试图在后台通知弹卡",
                    {"type": "request_upload", "title": "不应弹出"},
                ),
                make_finish_completion("好的，已静默记录通知。"),
            )
            t_biz = await manager.submit_business_notification(alice, text="系统通知")
            await t_biz.result()
            assert sub.queue.empty()
            biz_tool_msgs = "\n".join(
                str(m.get("content") or "") for m in chat.calls[-1]["messages"] if m.get("role") == "tool"
            )
            assert "后台业务任务严禁弹出端侧卡片" in biz_tool_msgs

            # 5. inbox_pre_reply_interrupt 拦截未提交时绝不下发幽灵卡片。
            mid_sent = {"done": False}
            seen_before_commit: list[bool] = []
            orig_list_notes = manager._work_note_service.list_notes

            async def _inject_mid_msg(*args: Any, **kwargs: Any) -> Any:
                res = await orig_list_notes(*args, **kwargs)
                if not mid_sent["done"]:
                    mid_sent["done"] = True
                    await manager.submit_user_message(alice, message="补充一句新要求")
                return res

            chat.enqueue(
                lambda _m, _t, _i: make_tool_call_completion("recall_my_context", {"query": "随便"}),
                lambda _m, _t, _i: _make_finish_completion_with_action(
                    "先回复你，请上传。", {"type": "request_upload", "title": "拦截前卡片"}
                ),
                lambda _m, _t, _i: (
                    seen_before_commit.append(sub.queue.empty())
                    or _make_finish_completion_with_action(
                        "合并补充后请上传。", {"type": "request_upload", "title": "提交后正式卡"}
                    )
                ),
                make_finish_completion("补充任务完成。"),
            )
            manager._work_note_service.list_notes = _inject_mid_msg  # type: ignore[method-assign]
            try:
                t_inbox = await manager.submit_user_message(alice, message="帮我准备上传")
                await t_inbox.result()
            finally:
                manager._work_note_service.list_notes = orig_list_notes  # type: ignore[method-assign]

            emitted_titles: list[str] = []
            while not sub.queue.empty():
                en, ep = sub.queue.get_nowait()
                if en == "ui.surface":
                    emitted_titles.append(ep["payload"]["title"])
            assert "拦截前卡片" not in emitted_titles
            assert "提交后正式卡" in emitted_titles
            assert all(seen_before_commit)


@pytest.mark.asyncio
async def test_artifact_download_and_safe_inline_preview(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 GET /artifacts/{id}/download 权限、懒清引用、viewed 记录、安全白名单 inline 与高危 MIME 强转 attachment、RFC 5987 防注入。"""
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    async with app.router.lifespan_context(app):
        emp_repo: EmployeeRepository = app.state.employee_repo
        art_svc = app.state.artifact_service
        ref_svc = app.state.reference_service

        alice = await emp_repo.create(
            employee_id="emp-dl-a", display_name="下载甲", auth_subject="sub-dla", wisp_tree_id="tree-dla"
        )
        bob = await emp_repo.create(
            employee_id="emp-dl-b", display_name="下载乙", auth_subject="sub-dlb", wisp_tree_id="tree-dlb"
        )
        tok_a = await _issue_token(isolated_redis, alice)
        tok_b = await _issue_token(isolated_redis, bob)
        hdr_a = {"Authorization": f"Bearer {tok_a}"}
        hdr_b = {"Authorization": f"Bearer {tok_b}"}

        # 含中文与特殊引号/换行符的文件名，核验 RFC 5987 防注入。
        cn_name = '报价单"2026"\r\n最终版.txt'
        a_txt = (
            await art_svc.upload_artifact(
                alice.employee_id, filename=cn_name, content_bytes="你好世界".encode("utf-8"), mime_type="text/plain", visibility="private"
            )
        ).artifact
        a_pdf = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="spec.pdf", content_bytes=b"%PDF-1.4\n%test\n", mime_type="application/pdf", visibility="shareable"
            )
        ).artifact
        a_png = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="pic.png", content_bytes=b"\x89PNG\r\n\x1a\n", mime_type="image/png", visibility="shareable"
            )
        ).artifact
        a_html = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="evil.html", content_bytes=b"<script>alert(1)</script>", mime_type="text/html", visibility="shareable"
            )
        ).artifact
        a_svg = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="evil.svg", content_bytes=b"<svg onload=alert(1)></svg>", mime_type="image/svg+xml", visibility="shareable"
            )
        ).artifact

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. 未认证 401
            assert (await client.get(f"{_API}/artifacts/{a_txt.artifact_id}/download")).status_code == 401

            # 2. 本人隐藏文件下载默认 attachment，带安全响应头与 RFC 5987 中文 filename*
            r_own = await client.get(f"{_API}/artifacts/{a_txt.artifact_id}/download", headers=hdr_a)
            assert r_own.status_code == 200
            assert r_own.content == "你好世界".encode("utf-8")
            assert r_own.headers["x-content-type-options"] == "nosniff"
            assert r_own.headers["cache-control"] == "private, no-store"
            cd_own = r_own.headers["content-disposition"]
            assert cd_own.startswith("attachment;")
            assert "\r" not in cd_own and "\n" not in cd_own
            assert quote("报价单\"2026\"最终版.txt", safe="") in cd_own

            # 3. 安全 MIME（PDF / PNG / TXT）传 disposition=inline 允许 inline；同事访问公开件记 viewed。
            for art_obj in (a_pdf, a_png):
                r_in = await client.get(
                    f"{_API}/artifacts/{art_obj.artifact_id}/download?disposition=inline", headers=hdr_b
                )
                assert r_in.status_code == 200
                assert r_in.headers["content-disposition"].startswith("inline;")
                assert r_in.headers["x-content-type-options"] == "nosniff"
                assert r_in.headers["cache-control"] == "private, no-store"
            r_txt_in = await client.get(
                f"{_API}/artifacts/{a_txt.artifact_id}/download?disposition=inline", headers=hdr_a
            )
            assert r_txt_in.status_code == 200 and r_txt_in.headers["content-disposition"].startswith("inline;")

            refs_b = await ref_svc.list_resolved_references(bob.employee_id, ref_type="artifact")
            assert {r.ref_id for r in refs_b} >= {a_pdf.artifact_id, a_png.artifact_id}

            # 4. 高危 MIME（text/html / image/svg+xml）即使传 disposition=inline 仍强制 attachment。
            for bad_art in (a_html, a_svg):
                r_bad = await client.get(
                    f"{_API}/artifacts/{bad_art.artifact_id}/download?disposition=inline", headers=hdr_b
                )
                assert r_bad.status_code == 200
                assert r_bad.headers["content-disposition"].startswith("attachment;")
                assert r_bad.headers["x-content-type-options"] == "nosniff"
                assert r_bad.headers["cache-control"] == "private, no-store"

            # 5. 他人隐藏件 404；公开件切回 private 后再下载返回 404 并懒清 Bob 旧引用。
            assert (await client.get(f"{_API}/artifacts/{a_txt.artifact_id}/download", headers=hdr_b)).status_code == 404
            await art_svc.update_visibility(alice.employee_id, artifact_id=a_pdf.artifact_id, visibility="private")
            assert (await client.get(f"{_API}/artifacts/{a_pdf.artifact_id}/download", headers=hdr_b)).status_code == 404
            refs_b_after = await ref_svc.list_resolved_references(bob.employee_id, ref_type="artifact")
            assert a_pdf.artifact_id not in {r.ref_id for r in refs_b_after}

            # 6. 删除后本人下载返回 404。
            await art_svc.delete_artifact(alice.employee_id, artifact_id=a_png.artifact_id)
            assert (await client.get(f"{_API}/artifacts/{a_png.artifact_id}/download", headers=hdr_a)).status_code == 404


@pytest.mark.asyncio
async def test_manage_my_artifact_and_work_note_set_visibility(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 manage_my_artifact（改可见性/收同事卡/永久删除收双端卡/越权/参数校验）与 manage_work_note(set_visibility)（原地改态/防泄拦截/互斥）。"""
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    async with app.router.lifespan_context(app):
        emp_repo: EmployeeRepository = app.state.employee_repo
        art_svc = app.state.artifact_service
        note_svc = app.state.work_note_service
        relay_svc = app.state.relay_service
        hub: ClientEventHub = app.state.client_event_hub

        alice = await emp_repo.create(
            employee_id="emp-mg-a", display_name="管理甲", auth_subject="sub-mga", wisp_tree_id="tree-mga"
        )
        bob = await emp_repo.create(
            employee_id="emp-mg-b", display_name="管理乙", auth_subject="sub-mgb", wisp_tree_id="tree-mgb"
        )
        tools_a = build_foreground_wisp_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=note_svc,
            artifact_service=art_svc,
            relay_service=relay_svc,
            max_hops=3,
        )
        reg_a = ToolRegistry(list(tools_a))

        # 1. manage_my_artifact：本人切 shareable -> private（收起同事卡），永久删除（删盘+墓碑+收起本人及同事卡）。
        a_art = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="deck.txt", content_bytes="绝对绝密核心参数片段".encode("utf-8"), visibility="private"
            )
        ).artifact
        b_art = (
            await art_svc.upload_artifact(
                bob.employee_id, filename="bob.txt", content_bytes="乙文件".encode("utf-8"), visibility="shareable"
            )
        ).artifact

        ex_pub = await reg_a.execute(
            "manage_my_artifact",
            reg_a.entries["manage_my_artifact"].arguments_model(
                artifact_id=a_art.artifact_id, action="set_visibility", visibility="shareable"
            ),
            hook_context=ToolHookContext(),
        )
        assert ex_pub.result.status == "succeeded"
        assert (await art_svc.get_accessible_artifact(alice.employee_id, artifact_id=a_art.artifact_id)).visibility == "shareable"

        bob_surf = hub.open_surface(bob.employee_id, kind="show_artifact", payload={"artifact_id": a_art.artifact_id})
        alice_surf = hub.open_surface(alice.employee_id, kind="show_artifact", payload={"artifact_id": a_art.artifact_id})
        ex_priv = await reg_a.execute(
            "manage_my_artifact",
            reg_a.entries["manage_my_artifact"].arguments_model(
                artifact_id=a_art.artifact_id, action="set_visibility", visibility="private"
            ),
            hook_context=ToolHookContext(),
        )
        assert ex_priv.result.status == "succeeded"
        assert hub.get_surface_for_owner(bob.employee_id, bob_surf.surface_id).status == "dismissed"
        assert hub.get_surface_for_owner(alice.employee_id, alice_surf.surface_id).status == "open"

        # 参数缺失/冲突及越权操作他人原件均拒绝（correctable）。
        for bad_kwargs in (
            {"artifact_id": a_art.artifact_id, "action": "set_visibility"},
            {"artifact_id": a_art.artifact_id, "action": "delete", "visibility": "private"},
            {"artifact_id": b_art.artifact_id, "action": "set_visibility", "visibility": "private"},
            {"artifact_id": b_art.artifact_id, "action": "delete"},
        ):
            ex_bad = await reg_a.execute(
                "manage_my_artifact",
                reg_a.entries["manage_my_artifact"].arguments_model(**bad_kwargs),
                hook_context=ToolHookContext(),
            )
            assert ex_bad.result.status == "failed"

        # 删除本人原件：删盘 + 墓碑 + 收起本人与同事 show_artifact 卡。
        file_path = art_svc._resolve_storage_path(a_art.storage_uri)
        assert file_path.is_file()
        bob_surf2 = hub.open_surface(bob.employee_id, kind="show_artifact", payload={"artifact_id": a_art.artifact_id})
        ex_del = await reg_a.execute(
            "manage_my_artifact",
            reg_a.entries["manage_my_artifact"].arguments_model(artifact_id=a_art.artifact_id, action="delete"),
            hook_context=ToolHookContext(),
        )
        assert ex_del.result.status == "succeeded"
        assert not file_path.exists()
        assert hub.get_surface_for_owner(alice.employee_id, alice_surf.surface_id).status == "dismissed"
        assert hub.get_surface_for_owner(bob.employee_id, bob_surf2.surface_id).status == "dismissed"

        # 2. manage_work_note(action="set_visibility")：原地改态不新建重复笔记 + 隐藏原件防泄 + 互斥拒绝。
        plain_note = (await note_svc.append_note(alice.employee_id, content="周四下午评审发版", category="fact", visibility="private")).note
        before_count = len(await note_svc.list_notes(alice.employee_id))
        ex_nv = await reg_a.execute(
            "manage_work_note",
            reg_a.entries["manage_work_note"].arguments_model(
                note_id=plain_note.note_id,
                action="set_visibility",
                expected_version=plain_note.version,
                visibility="shareable",
            ),
            hook_context=ToolHookContext(),
        )
        assert ex_nv.result.status == "succeeded"
        assert len(await note_svc.list_notes(alice.employee_id)) == before_count
        assert (await note_svc.get_accessible_note(alice.employee_id, note_id=plain_note.note_id)).visibility == "shareable"
        assert "公开（shareable" in (ex_nv.result.content.text or "")

        # 含隐藏/敏感原件片段的笔记切 shareable 必须被防泄守卫拦截。
        secret_art = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="sealed.txt", content_bytes="秘密代号梧桐九号".encode("utf-8"), visibility="private"
            )
        ).artifact
        _ = secret_art
        leaky_note = (
            await note_svc.append_note(alice.employee_id, content="备忘：秘密代号梧桐九号待核", category="fact", visibility="private")
        ).note
        ex_leak = await reg_a.execute(
            "manage_work_note",
            reg_a.entries["manage_work_note"].arguments_model(
                note_id=leaky_note.note_id,
                action="set_visibility",
                expected_version=leaky_note.version,
                visibility="shareable",
            ),
            hook_context=ToolHookContext(),
        )
        assert ex_leak.result.status == "failed"
        assert (await note_svc.get_accessible_note(alice.employee_id, note_id=leaky_note.note_id)).visibility == "private"

        # 与 new_relative_path 互斥 / 缺少 visibility 拒绝。
        plain_v = (await note_svc.get_accessible_note(alice.employee_id, note_id=plain_note.note_id)).version
        for bad_note_kwargs in (
            {"note_id": plain_note.note_id, "action": "set_visibility", "expected_version": plain_v},
            {
                "note_id": plain_note.note_id,
                "action": "set_visibility",
                "expected_version": plain_v,
                "visibility": "private",
                "new_relative_path": "conflict/path.md",
            },
        ):
            ex_nb = await reg_a.execute(
                "manage_work_note",
                reg_a.entries["manage_work_note"].arguments_model(**bad_note_kwargs),
                hook_context=ToolHookContext(),
            )
            assert ex_nb.result.status == "failed"


@pytest.mark.asyncio
async def test_events_stream_neural_progress_proactive_no_card_and_artifact_dismiss(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 /events/stream 鉴权/ready/心跳、神经互联 progress 与 manage_my_artifact 进度、小纸条静默、主动提醒零弹卡神经话术、首字前打断撤卡与删原件收卡。"""

    class _DictSearchFakeHyMemoryClient(FakeHyMemoryClient):
        async def async_search(self, query: str = "", **kwargs: Any) -> dict[str, Any]:
            self.search_calls.append({"query": query, "kwargs": kwargs})
            return {"success": True, "memories": {"schema": [], "proactive": [], "normal": []}}

    chat = FakeChatProvider()
    hm = _DictSearchFakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path, proactive=True, cooldown=0),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    async with app.router.lifespan_context(app):
        emp_repo: EmployeeRepository = app.state.employee_repo
        art_svc = app.state.artifact_service
        relay_svc = app.state.relay_service
        guide_svc = app.state.guidance_service
        manager = app.state.agent_manager
        hub: ClientEventHub = app.state.client_event_hub

        alice = await emp_repo.create(
            employee_id="emp-ev-a", display_name="事件甲", auth_subject="sub-eva", wisp_tree_id="tree-eva"
        )
        bob = await emp_repo.create(
            employee_id="emp-ev-b", display_name="事件乙", auth_subject="sub-evb", wisp_tree_id="tree-evb"
        )
        token_a = await _issue_token(isolated_redis, alice)
        headers_a = {"Authorization": f"Bearer {token_a}"}

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.get(f"{_API}/events/stream")).status_code == 401

            fast_hub = ClientEventHub(heartbeat_seconds=0.05)
            fake_req = _FakeRequest()
            gen = _client_events_generator(fast_hub, employee_id=alice.employee_id, request=fake_req)  # type: ignore[arg-type]
            first_chunk = await anext(gen)
            assert first_chunk.startswith("event: ready\n")
            assert json.loads(first_chunk.split("data: ", 1)[1])["active_surface"] is None
            assert await anext(gen) == ": keepalive\n\n"
            fake_req.disconnected = True
            with pytest.raises(StopAsyncIteration):
                await anext(gen)

            await guide_svc.leave_note(
                alice.employee_id, topic="绝密督导小纸条主题", guidance_text="绝密小纸条内容不应出现在进度"
            )
            sample_art = (
                await art_svc.upload_artifact(
                    alice.employee_id, filename="voice_doc.txt", content_bytes="语音文件".encode("utf-8"), visibility="private"
                )
            ).artifact
            fake_session = _FakeVoiceSession()
            handler = WispVoiceHandler(
                employee=alice,
                agent_manager=manager,
                employee_repo=emp_repo,
                relay_service=relay_svc,
                policy=app.state.settings.wisp,
                clock=time.monotonic,
                client_event_hub=hub,
            )
            chat.enqueue(
                make_tool_call_completion("recall_memory", {"query": "偏好"}),
                make_tool_call_completion("recall_my_context", {"query": "笔记"}),
                make_tool_call_completion("list_pending_relay", {}),
                make_tool_call_completion(
                    "manage_my_artifact",
                    {"artifact_id": sample_art.artifact_id, "action": "set_visibility", "visibility": "shareable"},
                ),
                make_tool_call_completion("update_guidance_note", {"slot": 1, "status": "done", "note": "已确认"}),
                _make_finish_completion_with_action(
                    "查好啦，请看这个文件上传卡。",
                    {"type": "request_upload", "title": "上传语音测试卡"},
                ),
            )
            captured: list[tuple[str, dict[str, Any]]] = []
            async with hub.subscribe(alice.employee_id) as sub:
                await handler.on_turn(fake_session, Turn(text="帮我全面查一下", language="zh", began=0.0, ended=1.0))  # type: ignore[arg-type]
                while not sub.queue.empty():
                    item = sub.queue.get_nowait()
                    if item is not None:
                        captured.append(item)

                prog_active = [(p["type"], p["message"]) for n, p in captured if n == "progress" and p["active"] is True]
                assert ("recall", "正在回忆相关记忆") in prog_active
                assert ("local-search", "正在检索个人工作记录") in prog_active
                assert ("a2a", "正在感应待回应脉络") in prog_active
                assert ("thinking", "正在整理文件") in prog_active
                joined_prog = json.dumps([p for n, p in captured if n == "progress"], ensure_ascii=False)
                for secret_word in ("小纸条", "督导", "绝密督导小纸条主题", "guidance", "box", "任务箱"):
                    assert secret_word.lower() not in joined_prog.lower()
                assert captured[-1][0] == "progress" and captured[-1][1]["active"] is False

                msg_id = fake_session.spoken[-1][0]
                surf_id = [p for n, p in captured if n == "ui.surface"][0]["surface_id"]
                await handler.on_heard(fake_session, msg_id, 3, "interrupted")  # type: ignore[arg-type]
                assert hub.get_surface_for_owner(alice.employee_id, surf_id).status == "open"
                await handler.on_heard(fake_session, msg_id, 0, "interrupted")  # type: ignore[arg-type]
                assert hub.get_surface_for_owner(alice.employee_id, surf_id).status == "dismissed"

            # 主动语音提醒：零弹卡 + 神经互联话术。
            relay, _ = await relay_svc.send_outbound_relay(
                bob.employee_id, to_employee_id=alice.employee_id, intent="ask", summary="请确认下周排期"
            )
            cur_relay = (await relay_svc.get_relay(alice.employee_id, relay_id=relay.relay_id)).relay
            if cur_relay.status == "waiting_reply":
                cur_relay = (
                    await relay_svc.resolve_relay(
                        alice.employee_id,
                        relay_id=relay.relay_id,
                        action="request_owner_review",
                        expected_version=cur_relay.version,
                        restricted_relay_id=relay.relay_id,
                    )
                ).relay
            assert cur_relay.status == "pending_owner_review"
            handler2 = WispVoiceHandler(
                employee=alice,
                agent_manager=manager,
                employee_repo=emp_repo,
                relay_service=relay_svc,
                policy=app.state.settings.wisp,
                clock=time.monotonic,
                client_event_hub=hub,
            )
            handler2.set_last_activity_at(time.monotonic() - 10)
            assert await handler2.maybe_proactive_outreach(fake_session) is True  # type: ignore[arg-type]
            assert hub._states[alice.employee_id].active_surface is None
            assert handler2.proactive_messages[-1] == (
                f"刚从团队脉络里感应到{bob.display_name}那边有一项工作问询需要你拿个主意，"
                "方便现在听一下吗？不方便就先放着。"
            )

            # DELETE artifact 自动收卡
            art = (
                await art_svc.upload_artifact(
                    alice.employee_id, filename="del.txt", content_bytes="删除测试".encode("utf-8")
                )
            ).artifact
            art_surf = hub.open_surface(
                alice.employee_id, kind="show_artifact", payload={"artifact_id": art.artifact_id}
            )
            del_resp = await client.delete(f"{_API}/artifacts/{art.artifact_id}", headers=headers_a)
            assert del_resp.status_code == 200
            assert hub.get_surface_for_owner(alice.employee_id, art_surf.surface_id).status == "dismissed"

            # HTTP /events/stream 首帧 ready 快照
            ready_surf = hub.open_surface(
                alice.employee_id,
                kind="request_upload",
                payload={"title": "重连快照卡", "hint": "", "default_visibility": "private", "accept_types": ["any"]},
            )
            hub.close()
            sse_resp = await client.get(f"{_API}/events/stream", headers=headers_a)
            assert sse_resp.status_code == 200
            assert "text/event-stream" in sse_resp.headers["content-type"]
            assert sse_resp.headers["cache-control"] == "no-cache"
            assert sse_resp.headers["x-accel-buffering"] == "no"
            parsed = _parse_sse_events(sse_resp.text)
            assert parsed[0][0] == "ready"
            assert parsed[0][1]["active_surface"]["surface_id"] == ready_surf.surface_id


@pytest.mark.asyncio
async def test_surface_action_two_signals_idempotency_voice_followup_and_task_fallback(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 POST /surfaces/{id}/action 仅受理 3 动作、拒绝旧动作与多余字段、越权 404、非法不关单、并发双击幂等、语音接话与离线 task 回退。"""
    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )
    async with app.router.lifespan_context(app):
        emp_repo: EmployeeRepository = app.state.employee_repo
        art_svc = app.state.artifact_service
        manager = app.state.agent_manager
        hub: ClientEventHub = app.state.client_event_hub
        voice_registry = app.state.voice_registry

        alice = await emp_repo.create(
            employee_id="emp-sa-a", display_name="回执甲", auth_subject="sub-saa", wisp_tree_id="tree-saa"
        )
        bob = await emp_repo.create(
            employee_id="emp-sa-b", display_name="回执乙", auth_subject="sub-sab", wisp_tree_id="tree-sab", department="研发部", title="工程师"
        )
        tok_a = await _issue_token(isolated_redis, alice)
        tok_b = await _issue_token(isolated_redis, bob)
        hdr_a = {"Authorization": f"Bearer {tok_a}"}
        hdr_b = {"Authorization": f"Bearer {tok_b}"}

        a_art = (
            await art_svc.upload_artifact(
                alice.employee_id, filename="quote.txt", content_bytes="报价单明细".encode("utf-8")
            )
        ).artifact
        b_art = (
            await art_svc.upload_artifact(
                bob.employee_id, filename="b_priv.txt", content_bytes="乙私密".encode("utf-8"), visibility="private"
            )
        ).artifact

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            up_surf = hub.open_surface(
                alice.employee_id,
                kind="request_upload",
                payload={"title": "上传报价", "hint": "", "default_visibility": "private", "accept_types": ["text"]},
            )
            # 1. 跨员工越权 404
            assert (
                await client.post(f"{_API}/surfaces/{up_surf.surface_id}/action", json={"action": "dismissed"}, headers=hdr_b)
            ).status_code == 404

            # 2. 已移除动作与多余字段一律 422 且不关闭卡片
            for bad_body in (
                {"action": "selected_colleague", "employee_id": bob.employee_id},
                {"action": "resolved_relay", "relay_id": "00000000-0000-4000-8000-000000000001"},
                {"action": "dismissed", "employee_id": bob.employee_id},
                {"action": "dismissed", "relay_id": "00000000-0000-4000-8000-000000000001"},
            ):
                assert (
                    await client.post(f"{_API}/surfaces/{up_surf.surface_id}/action", json=bad_body, headers=hdr_a)
                ).status_code == 422

            # 他人文件 404 且不关闭卡片
            assert (
                await client.post(
                    f"{_API}/surfaces/{up_surf.surface_id}/action",
                    json={"action": "uploaded", "artifact_id": b_art.artifact_id},
                    headers=hdr_a,
                )
            ).status_code == 404
            assert hub.get_surface_for_owner(alice.employee_id, up_surf.surface_id).status == "open"

            # 3. 并发双击幂等，仅 1 次 delivered_via='voice' 真正开口接话并带 note 补充。
            fake_session = _FakeVoiceSession()
            handler = WispVoiceHandler(
                employee=alice,
                agent_manager=manager,
                employee_repo=emp_repo,
                relay_service=app.state.relay_service,
                policy=app.state.settings.wisp,
                clock=time.monotonic,
                client_event_hub=hub,
            )
            handler.attach_session(fake_session)  # type: ignore[arg-type]
            voice_registry.bind_session(alice.employee_id, fake_session, handler)  # type: ignore[arg-type]

            chat.enqueue(make_finish_completion("收到你上传的报价单了，我来看一下。"))
            resps = await asyncio.gather(
                client.post(
                    f"{_API}/surfaces/{up_surf.surface_id}/action",
                    json={"action": "uploaded", "artifact_id": a_art.artifact_id, "note": "这是最新一版"},
                    headers=hdr_a,
                ),
                client.post(
                    f"{_API}/surfaces/{up_surf.surface_id}/action",
                    json={"action": "uploaded", "artifact_id": a_art.artifact_id, "note": "这是最新一版"},
                    headers=hdr_a,
                ),
                client.post(
                    f"{_API}/surfaces/{up_surf.surface_id}/action",
                    json={"action": "uploaded", "artifact_id": a_art.artifact_id, "note": "这是最新一版"},
                    headers=hdr_a,
                ),
            )
            assert all(r.status_code == 200 for r in resps)
            bodies = [r.json() for r in resps]
            fresh = [b for b in bodies if b["already_handled"] is False]
            dups = [b for b in bodies if b["already_handled"] is True]
            assert len(fresh) == 1 and len(dups) == 2
            assert fresh[0]["delivered_via"] == "voice" and fresh[0]["triggered_task_id"]
            assert all(d["delivered_via"] == "none" and d["triggered_task_id"] is None for d in dups)

            await asyncio.wait_for(fake_session.writers[-1].done_event.wait(), timeout=10.0)
            assert any("报价单" in text for _, text in fake_session.spoken)
            joined_call = json.dumps(chat.calls[-1]["messages"], ensure_ascii=False)
            assert "quote.txt" in joined_call and a_art.artifact_id in joined_call and "这是最新一版" in joined_call

            # 4. 解绑在线语音后回退 delivered_via='task'，cancelled 触发自然收尾，dismissed 静默 none。
            await handler.stop_proactive_watcher()
            voice_registry.unregister(alice.employee_id, handler)

            up_surf2 = hub.open_surface(
                alice.employee_id,
                kind="request_upload",
                payload={"title": "离线回退上传", "hint": "", "default_visibility": "private", "accept_types": ["text"]},
            )
            chat.enqueue(make_finish_completion("任务回退收到文件。"))
            fb_resp = await client.post(
                f"{_API}/surfaces/{up_surf2.surface_id}/action",
                json={"action": "uploaded", "artifact_id": a_art.artifact_id},
                headers=hdr_a,
            )
            assert fb_resp.status_code == 200
            fb_body = fb_resp.json()
            assert fb_body["delivered_via"] == "task" and fb_body["triggered_task_id"]
            task_obj = manager.get_task_for_owner(
                owner_employee_id=alice.employee_id, task_id=fb_body["triggered_task_id"]
            )
            assert task_obj is not None
            await task_obj.result()

            up_surf3 = hub.open_surface(
                alice.employee_id,
                kind="request_upload",
                payload={"title": "取消上传", "hint": "", "default_visibility": "private", "accept_types": ["any"]},
            )
            chat.enqueue(make_finish_completion("好的，先不传了。"))
            cancel_resp = await client.post(
                f"{_API}/surfaces/{up_surf3.surface_id}/action",
                json={"action": "cancelled"},
                headers=hdr_a,
            )
            assert cancel_resp.status_code == 200 and cancel_resp.json()["delivered_via"] == "task"
            await manager.get_task_for_owner(
                owner_employee_id=alice.employee_id, task_id=cancel_resp.json()["triggered_task_id"]
            ).result()

            show_surf = hub.open_surface(
                alice.employee_id, kind="show_artifact", payload={"artifact_id": a_art.artifact_id}
            )
            dismiss_resp = await client.post(
                f"{_API}/surfaces/{show_surf.surface_id}/action",
                json={"action": "dismissed"},
                headers=hdr_a,
            )
            assert dismiss_resp.status_code == 200
            assert dismiss_resp.json()["delivered_via"] == "none"
            assert dismiss_resp.json()["triggered_task_id"] is None
