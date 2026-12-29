"""T-028 端到端回归：原件透明度（private/shareable）、全公司公开检索、物理删除、cited_artifact_ids 与 004 迁移幂等。"""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import asyncmy
import pytest
from agent_core import schema_sql
from httpx import ASGITransport, AsyncClient

from app.agent.wisp import WispAgentManager
from app.agent.wisp.tool import build_foreground_wisp_tools
from app.agent.wisp.tool.relay import build_resolve_relay_tool
from app.agent.relay_miner.tool import FrozenAvatarPool, Stage2Submission, build_stage2_investigator_tools
from app.config import PROJECT_ROOT, Settings, load_raw_env
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import EXPECTED_ALL_TABLES, MySQLResource, get_all_baseline_ddl_statements
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.model.text_guard import SealedTextGuard
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.auth import RedisSessionStore
from app.service.errors import BusinessPolicyError, ResourceNotFoundError
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_API = "/artisan-engine/wisp/api"
_SECRET = "t028-artifact-visibility-secret-key-32c"


def _make_settings(mysql: MySQLResource, redis: RedisResource, tmp_path: Path) -> Settings:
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
        wisp=WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )


def _load_migration_004_statements() -> list[str]:
    mig_path = (
        PROJECT_ROOT.parent
        / "wisp-deploy"
        / "mysql"
        / "migrations"
        / "004-artifact-visibility-and-relay-artifacts.sql"
    )
    raw = mig_path.read_text(encoding="utf-8")
    lines = [ln for ln in raw.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


@pytest.mark.asyncio
async def test_public_search_inspect_toggle_and_physical_delete_e2e(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-t28-alice",
        display_name="林清源",
        aliases=("清源", "AliceLin"),
        department="交付部",
        title="架构师",
        auth_subject="sub-t28-alice",
        wisp_tree_id="tree-t28-alice",
    )
    bob = await emp_repo.create(
        employee_id="emp-t28-bob",
        display_name="周明澈",
        aliases=("老周",),
        department="财务部",
        title="经理",
        auth_subject="sub-t28-bob",
        wisp_tree_id="tree-t28-bob",
    )

    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin"
    )
    bob_token, *_ = await sessions.create(
        employee_id=bob.employee_id, auth_subject=bob.auth_subject, provider="web_pin"
    )

    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )

    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            alice_h = {"Authorization": f"Bearer {alice_token}"}
            bob_h = {"Authorization": f"Bearer {bob_token}"}

            # 1. 上传默认 private -> 同事不可查、不可读（404）
            secret_body = "季度交付复盘模板：第一步核对里程碑，第二步确认验收单。"
            up = await client.post(
                f"{_API}/artifacts/upload",
                headers=alice_h,
                files={"file": ("delivery_review_guide.txt", secret_body.encode("utf-8"), "text/plain")},
            )
            assert up.status_code == 201, up.text
            art_data = up.json()["artifact"]
            aid = art_data["artifact_id"]
            assert art_data["visibility"] == "private"
            assert art_data["deleted_at"] is None
            assert art_data["owner_display_name"] == "林清源"
            assert art_data["owner_department"] == "交付部"

            assert (await client.get(f"{_API}/artifacts/public", headers=bob_h)).json() == []
            assert (await client.get(f"{_API}/artifacts/{aid}/content", headers=bob_h)).status_code == 404
            # 本人仍可阅读自己的 private 文件
            own_read = await client.get(f"{_API}/artifacts/{aid}/content", headers=alice_h)
            assert own_read.status_code == 200
            assert own_read.json()["visibility"] == "private"
            assert secret_body in own_read.json()["content_excerpt"]

            # 2. Alice 切换为 shareable -> Bob 按姓名、别名、ID、文件名关键词均能查到并阅读
            sw = await client.patch(
                f"{_API}/artifacts/{aid}/visibility",
                headers=alice_h,
                json={"visibility": "shareable"},
            )
            assert sw.status_code == 200 and sw.json()["visibility"] == "shareable"

            for params in (
                {"owner_name": "林清源"},
                {"owner_name": "AliceLin"},
                {"owner_employee_id": alice.employee_id},
                {"query": "review_guide"},
            ):
                pub_list = await client.get(f"{_API}/artifacts/public", headers=bob_h, params=params)
                assert pub_list.status_code == 200
                ids = [x["artifact_id"] for x in pub_list.json()]
                assert ids == [aid], (params, ids)

            bob_read = await client.get(f"{_API}/artifacts/{aid}/content", headers=bob_h)
            assert bob_read.status_code == 200
            assert bob_read.json()["owner_display_name"] == "林清源"
            assert bob_read.json()["owner_department"] == "交付部"
            assert bob_read.json()["visibility"] == "shareable"
            assert secret_body in bob_read.json()["content_excerpt"]

            # 工具层路径：Bob 调 list_public_artifacts + inspect_artifact
            art_svc: ArtifactService = app.state.artifact_service
            bob_tools = {
                t.name: t
                for t in build_foreground_wisp_tools(
                    owner_employee_id=bob.employee_id,
                    work_note_service=app.state.work_note_service,
                    artifact_service=art_svc,
                    relay_service=app.state.relay_service,
                    max_hops=3,
                )
            }
            pub_exec = await bob_tools["list_public_artifacts"].executor(
                bob_tools["list_public_artifacts"].arguments_model(owner_name="清源")
            )
            assert pub_exec.result.status == "succeeded"
            assert pub_exec.result.tool_result["items"][0]["artifact_id"] == aid

            ins_exec = await bob_tools["inspect_artifact"].executor(
                bob_tools["inspect_artifact"].arguments_model(artifact_id=aid)
            )
            assert ins_exec.result.status == "succeeded"
            assert ins_exec.result.tool_result["visibility"] == "shareable"
            assert secret_body in ins_exec.result.tool_result["content_excerpt"]

            # 3. 切回 private -> Bob 立即不可查不可读
            sw_back = await client.patch(
                f"{_API}/artifacts/{aid}/visibility",
                headers=alice_h,
                json={"visibility": "private"},
            )
            assert sw_back.status_code == 200 and sw_back.json()["visibility"] == "private"
            assert (await client.get(f"{_API}/artifacts/public", headers=bob_h)).json() == []
            assert (await client.get(f"{_API}/artifacts/{aid}/content", headers=bob_h)).status_code == 404
            ins_denied = await bob_tools["inspect_artifact"].executor(
                bob_tools["inspect_artifact"].arguments_model(artifact_id=aid)
            )
            assert ins_denied.result.status == "failed"
            assert ins_denied.result.tool_result["code"] == "artifact_not_found"

            # 4. 越权 DELETE 返回 404 且原件与磁盘完好；本人 DELETE 物理删盘 + 重复幂等 + 后台也不可再读
            rec_before = await app.state.artifact_repo.get_for_owner(
                owner_employee_id=alice.employee_id, artifact_id=aid
            )
            assert rec_before is not None
            disk_path = Path(rec_before.storage_uri.removeprefix("file://"))
            assert disk_path.exists()

            assert (await client.delete(f"{_API}/artifacts/{aid}", headers=bob_h)).status_code == 404
            assert disk_path.exists()

            del1 = await client.delete(f"{_API}/artifacts/{aid}", headers=alice_h)
            assert del1.status_code == 200
            assert del1.json() == {"artifact_id": aid, "deleted": True, "no_change": False}
            assert not disk_path.exists()

            del2 = await client.delete(f"{_API}/artifacts/{aid}", headers=alice_h)
            assert del2.status_code == 200
            assert del2.json() == {"artifact_id": aid, "deleted": True, "no_change": True}

            assert (await client.get(f"{_API}/artifacts", headers=alice_h)).json() == []
            assert (await client.get(f"{_API}/artifacts/public", headers=bob_h)).json() == []
            assert (await client.get(f"{_API}/artifacts/{aid}/content", headers=alice_h)).status_code == 404

            # 后台与冻结分身即使传 include_withdrawn=True 也彻底不可见/不可读
            assert await art_svc.list_artifacts_for_background(alice.employee_id, include_withdrawn=True) == []
            with pytest.raises(ResourceNotFoundError):
                await art_svc.inspect_artifact_for_background(alice.employee_id, aid)

            stage2_tools = {
                t.name: t
                for t in build_stage2_investigator_tools(
                    run_id="r-t28",
                    event_id=str(uuid.uuid4()),
                    dry_run=True,
                    avatar_pool=FrozenAvatarPool(
                        wisp_manager=app.state.agent_manager,
                        employee_repo=app.state.employee_repo,
                    ),
                    artifact_service=art_svc,
                    guidance_service=app.state.guidance_service,
                    guidance_max_active=5,
                    submission=Stage2Submission(),
                )
            }
            s2_meta = await stage2_tools["list_employee_artifacts_meta"].executor(
                stage2_tools["list_employee_artifacts_meta"].arguments_model(
                    employee_id=alice.employee_id, include_withdrawn=True
                )
            )
            assert s2_meta.result.status == "succeeded"
            assert s2_meta.result.tool_result["artifacts"] == []
            s2_chunk = await stage2_tools["read_employee_artifact_chunk"].executor(
                stage2_tools["read_employee_artifact_chunk"].arguments_model(
                    employee_id=alice.employee_id, artifact_id=aid
                )
            )
            assert s2_chunk.result.status == "failed"


@pytest.mark.asyncio
async def test_cited_artifact_ids_outbound_restricted_direct_reply_and_confirm_reply(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-c-alice", display_name="陈甲", auth_subject="sub-ca", wisp_tree_id="tree-ca"
    )
    bob = await emp_repo.create(
        employee_id="emp-c-bob", display_name="李乙", auth_subject="sub-cb", wisp_tree_id="tree-cb"
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    bob_token, *_ = await sessions.create(
        employee_id=bob.employee_id, auth_subject=bob.auth_subject, provider="web_pin"
    )

    chat = FakeChatProvider()
    hm = FakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )

    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            art_svc: ArtifactService = app.state.artifact_service
            relay_svc: RelayService = app.state.relay_service
            relay_repo: RelayRepository = app.state.relay_repo
            manager: WispAgentManager = app.state.agent_manager

            pub_bob = (
                await art_svc.upload_artifact(
                    bob.employee_id,
                    filename="onboarding_sop.md",
                    content_bytes="入职SOP公开指南正文".encode("utf-8"),
                    mime_type="text/markdown",
                    visibility="shareable",
                )
            ).artifact
            priv_bob = (
                await art_svc.upload_artifact(
                    bob.employee_id,
                    filename="salary_secret.txt",
                    content_bytes="绝密薪资表内容_88776655".encode("utf-8"),
                    mime_type="text/plain",
                    visibility="private",
                )
            ).artifact
            del_bob = (
                await art_svc.upload_artifact(
                    bob.employee_id,
                    filename="old_guide.txt",
                    content_bytes="已废弃文档".encode("utf-8"),
                    mime_type="text/plain",
                    visibility="shareable",
                )
            ).artifact
            await art_svc.delete_artifact(bob.employee_id, artifact_id=del_bob.artifact_id)
            pub_alice = (
                await art_svc.upload_artifact(
                    alice.employee_id,
                    filename="alice_public.txt",
                    content_bytes="甲的公开文件".encode("utf-8"),
                    mime_type="text/plain",
                    visibility="shareable",
                )
            ).artifact

            # 1. send_wisp_message 拒绝 private / deleted / 他人原件，放行本人 shareable 且投递文本含文件名与 artifact_id
            for bad_id in (priv_bob.artifact_id, del_bob.artifact_id, pub_alice.artifact_id):
                with pytest.raises(BusinessPolicyError):
                    await relay_svc.send_outbound_relay(
                        bob.employee_id,
                        to_employee_id=alice.employee_id,
                        intent="notify",
                        summary="看下文件",
                        no_reply_needed=True,
                        cited_artifact_ids=[bad_id],
                    )

            chat.enqueue(make_finish_completion("收到通知。"))
            sent, delivered = await relay_svc.send_outbound_relay(
                bob.employee_id,
                to_employee_id=alice.employee_id,
                intent="notify",
                summary="请参考入职指南",
                no_reply_needed=True,
                cited_artifact_ids=[pub_bob.artifact_id],
            )
            assert delivered is True and sent.cited_artifact_ids == (pub_bob.artifact_id,)
            await manager.wait_background_tasks()
            notify_prompt = json.dumps(chat.calls[-1]["messages"], ensure_ascii=False)
            assert "onboarding_sop.md" in notify_prompt
            assert pub_bob.artifact_id in notify_prompt

            # 2. 方案 A 受限评估：recall_my_context 仅返回本人 shareable 原件元数据（零读盘），仅凭 cited_artifact_ids 直答成功
            ask = await relay_repo.create_outbound(
                owner_employee_id=alice.employee_id,
                to_employee_id=bob.employee_id,
                intent="ask",
                summary="有公开入职SOP吗？",
            )
            with pytest.raises(BusinessPolicyError) as empty_exc:
                await relay_svc.resolve_relay(
                    bob.employee_id,
                    relay_id=ask.relay_id,
                    action="reply_direct",
                    reply_summary="空引用测试",
                    cited_note_ids=[],
                    cited_artifact_ids=[],
                    restricted_relay_id=ask.relay_id,
                )
            assert empty_exc.value.code == "cited_evidence_required"

            for bad_id in (priv_bob.artifact_id, del_bob.artifact_id, pub_alice.artifact_id):
                with pytest.raises(BusinessPolicyError):
                    await relay_svc.resolve_relay(
                        bob.employee_id,
                        relay_id=ask.relay_id,
                        action="reply_direct",
                        reply_summary="非法引用",
                        cited_artifact_ids=[bad_id],
                        restricted_relay_id=ask.relay_id,
                    )

            read_bytes_hits = 0
            orig_read_bytes = Path.read_bytes
            root = art_svc.artifacts_root

            def _spy_read(self: Path):
                nonlocal read_bytes_hits
                if self.resolve().is_relative_to(root):
                    read_bytes_hits += 1
                return orig_read_bytes(self)

            monkeypatch.setattr(Path, "read_bytes", _spy_read)
            calls_before = len(chat.calls)
            chat.enqueue(
                make_tool_call_completion("recall_my_context", {"include_artifacts": True, "include_relays": True}),
                make_tool_call_completion(
                    "resolve_relay",
                    {
                        "relay_id": ask.relay_id,
                        "action": "reply_direct",
                        "reply_summary": "已推荐公开的入职 SOP 文档。",
                        "cited_note_ids": [],
                        "cited_artifact_ids": [pub_bob.artifact_id],
                    },
                ),
                make_finish_completion("直答完成"),
                make_finish_completion("甲收到回执"),
                make_finish_completion("乙收到透明通知"),
            )
            await manager.evaluate_inbound_relay_restricted(bob, ask)
            await manager.wait_background_tasks()
            assert read_bytes_hits == 0

            # 验证 recall 结果含公开原件元数据且不含 private 原件
            recall_seen = json.dumps(chat.calls[calls_before + 1]["messages"], ensure_ascii=False)
            assert "onboarding_sop.md" in recall_seen
            assert pub_bob.artifact_id in recall_seen
            assert "salary_secret.txt" not in recall_seen
            assert "old_guide.txt" not in recall_seen

            # 验证回执与主人透明通知均携带文件名与 artifact_id
            tail_texts = json.dumps([c["messages"] for c in chat.calls[calls_before + 3 :]], ensure_ascii=False)
            assert "onboarding_sop.md" in tail_texts
            assert pub_bob.artifact_id in tail_texts

            updated = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=ask.relay_id)
            assert updated is not None and updated.status == "answered_direct"
            assert updated.cited_artifact_ids == (pub_bob.artifact_id,)

            # 3. confirm-reply HTTP 接口携带本人 shareable cited_artifact_ids 成功并回显；携带 private 拒绝
            ask2 = await relay_repo.create_outbound(
                owner_employee_id=alice.employee_id,
                to_employee_id=bob.employee_id,
                intent="ask",
                summary="再发一份确认",
            )
            ask2 = await relay_repo.request_owner_review(
                owner_employee_id=bob.employee_id,
                relay_id=ask2.relay_id,
                expected_version=ask2.version,
            )
            bob_h = {"Authorization": f"Bearer {bob_token}"}
            bad_confirm = await client.post(
                f"{_API}/relays/{ask2.relay_id}/confirm-reply",
                headers=bob_h,
                json={
                    "reply_summary": "附私密文件",
                    "expected_version": ask2.version,
                    "cited_artifact_ids": [priv_bob.artifact_id],
                },
            )
            assert bad_confirm.status_code == 400
            chat.enqueue(make_finish_completion("甲收到确认回复"))
            ok_confirm = await client.post(
                f"{_API}/relays/{ask2.relay_id}/confirm-reply",
                headers=bob_h,
                json={
                    "reply_summary": "请查看入职 SOP",
                    "expected_version": ask2.version,
                    "cited_artifact_ids": [pub_bob.artifact_id],
                },
            )
            assert ok_confirm.status_code == 200
            assert ok_confirm.json()["relay"]["cited_artifact_ids"] == [pub_bob.artifact_id]


@pytest.mark.asyncio
async def test_migration_004_is_idempotent_and_backfills_legacy_approval_status() -> None:
    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password

    temp_db = f"wisp_test_mig004_{uuid.uuid4().hex[:10]}"
    conn = await asyncmy.connect(
        host=host,
        port=port,
        user="root",
        password=root_password,
        connect_timeout=5,
        autocommit=True,
    )
    db_created = False
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                f"CREATE DATABASE `{temp_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
            )
            db_created = True
            await cur.execute(f"USE `{temp_db}`")
            await cur.execute(
                """
                CREATE TABLE wisp_artifacts (
                    artifact_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
                    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
                    storage_uri VARCHAR(512) NOT NULL,
                    filename VARCHAR(255) NOT NULL,
                    mime_type VARCHAR(128) NOT NULL,
                    size_bytes BIGINT UNSIGNED NOT NULL,
                    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL,
                    sensitivity_level VARCHAR(32) NOT NULL DEFAULT 'unclassified',
                    approval_status VARCHAR(32) NOT NULL DEFAULT 'pending',
                    withdrawn_at DATETIME(6) NULL,
                    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
                    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
                    PRIMARY KEY (artifact_id),
                    KEY idx_wisp_artifacts_owner_time (employee_id, withdrawn_at, created_at),
                    KEY idx_wisp_artifacts_approval (approval_status, sensitivity_level, created_at),
                    KEY idx_wisp_artifacts_owner_sha (employee_id, sha256)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
                """
            )
            await cur.execute(
                """
                CREATE TABLE wisp_relays (
                    relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
                    correlation_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
                    cited_note_ids_json JSON NOT NULL,
                    PRIMARY KEY (relay_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
                """
            )
            a_pend = str(uuid.uuid4())
            a_appr = str(uuid.uuid4())
            a_rej = str(uuid.uuid4())
            r_old = str(uuid.uuid4())
            await cur.execute(
                "INSERT INTO wisp_artifacts (artifact_id, employee_id, storage_uri, filename, mime_type, size_bytes, sha256, approval_status) VALUES "
                "(%s, 'e1', 'file:///p', 'p.txt', 'text/plain', 1, REPEAT('a',64), 'pending'),"
                "(%s, 'e1', 'file:///a', 'a.txt', 'text/plain', 1, REPEAT('b',64), 'approved'),"
                "(%s, 'e1', 'file:///r', 'r.txt', 'text/plain', 1, REPEAT('c',64), 'rejected')",
                (a_pend, a_appr, a_rej),
            )
            await cur.execute(
                "INSERT INTO wisp_relays (relay_id, correlation_id, cited_note_ids_json) VALUES (%s, %s, JSON_ARRAY())",
                (r_old, str(uuid.uuid4())),
            )

            stmts = _load_migration_004_statements()
            # 连续执行 2 次校验幂等
            for _run in range(2):
                for stmt in stmts:
                    await cur.execute(stmt)

            await cur.execute("SELECT artifact_id, visibility FROM wisp_artifacts")
            vis_map = dict(await cur.fetchall())
            assert vis_map == {a_pend: "private", a_appr: "shareable", a_rej: "private"}

            await cur.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_artifacts'",
                (temp_db,),
            )
            art_cols = {r[0] for r in await cur.fetchall()}
            assert "visibility" in art_cols and "approval_status" not in art_cols

            await cur.execute(
                "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_artifacts'",
                (temp_db,),
            )
            art_idxs = {r[0] for r in await cur.fetchall()}
            assert "idx_wisp_artifacts_public" in art_idxs and "idx_wisp_artifacts_approval" not in art_idxs

            await cur.execute("SELECT cited_artifact_ids_json FROM wisp_relays WHERE relay_id = %s", (r_old,))
            assert json.loads((await cur.fetchone())[0]) == []
    finally:
        try:
            if db_created:
                async with conn.cursor() as cur:
                    await cur.execute(f"DROP DATABASE IF EXISTS `{temp_db}`")
        finally:
            conn.close()


def _split_sql_file_statements(sql_text: str) -> list[str]:
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def _load_migration_statements(filename: str) -> list[str]:
    mig_path = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations" / filename
    raw_sql = mig_path.read_text(encoding="utf-8")
    lines = [ln for ln in raw_sql.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


@pytest.mark.asyncio
async def test_four_way_14_table_show_create_table_exact_parity() -> None:
    """四方 16 表 SHOW CREATE TABLE 逐字一致：001+002、schema_sql+文档、mysql.py、旧 14 表+004×2+005×2+006×2+007×2+008×2+009×2+010×2。"""
    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    live_db = raw.get("MYSQL_DATABASE") or "wisp"
    assert root_password

    init_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "init"
    sql_001 = (init_dir / "001-agent-core-schema.sql").read_text(encoding="utf-8")
    sql_002 = (init_dir / "002-wisp-schema.sql").read_text(encoding="utf-8")
    schema_md = (PROJECT_ROOT / "description" / "architecture" / "data" / "wisp-mysql-schema.md").read_text(
        encoding="utf-8"
    )
    doc_blocks = [b.strip().rstrip(";") for b in re.findall(r"```sql\n(.*?)```", schema_md, re.S)]
    assert len(doc_blocks) == 11, f"预期 11 个建表 DDL，实际 {len(doc_blocks)}"

    # 剥除 T-034/T-054/T-056 新增列与索引及最后两张表，模拟迁移 004..010 前的旧 14 表基线。
    old_002_base = sql_002.split("CREATE TABLE IF NOT EXISTS wisp_external_references", 1)[0].strip()
    old_002_base = (
        old_002_base.replace(
            "    relative_path VARCHAR(512) NOT NULL,\n"
            "    active_path VARCHAR(512) GENERATED ALWAYS AS (IF(withdrawn_at IS NULL, relative_path, NULL)) STORED,\n"
            "    title VARCHAR(200) NOT NULL DEFAULT '',\n"
            "    description VARCHAR(500) NOT NULL DEFAULT '',\n"
            "    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '',\n"
            "    size_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,\n"
            "    line_count INT UNSIGNED NOT NULL DEFAULT 0,\n",
            "    content TEXT NOT NULL,\n",
            1,
        )
        .replace(
            "    UNIQUE KEY uk_wisp_work_notes_idem (employee_id, idempotency_key),\n"
            "    UNIQUE KEY uq_work_notes_emp_active_path (employee_id, active_path),\n",
            "    UNIQUE KEY uk_wisp_work_notes_idem (employee_id, idempotency_key),\n",
            1,
        )
        .replace(
            "    KEY idx_wisp_work_notes_supersedes (supersedes_note_id),\n"
            "    KEY idx_wisp_work_notes_public (visibility, withdrawn_at, employee_id, updated_at)\n",
            "    KEY idx_wisp_work_notes_supersedes (supersedes_note_id)\n",
            1,
        )
    )
    legacy_002 = (
        old_002_base.replace(
            "    visibility VARCHAR(16) NOT NULL DEFAULT 'private',\n"
            "    render_status VARCHAR(24) NOT NULL DEFAULT 'skipped',\n"
            "    rendered_storage_uri VARCHAR(512) NULL,\n"
            "    rendered_mime_type VARCHAR(128) NULL,\n"
            "    rendered_size_bytes BIGINT UNSIGNED NULL,\n"
            "    rendered_sha256 CHAR(64) COLLATE utf8mb4_bin NULL,\n"
            "    rendered_page_count INT UNSIGNED NULL,\n"
            "    render_workflow_id VARCHAR(128) COLLATE utf8mb4_bin NULL,\n"
            "    render_gap_id VARCHAR(64) COLLATE utf8mb4_bin NULL,\n"
            "    render_error_code VARCHAR(64) COLLATE utf8mb4_bin NULL,\n"
            "    rendered_at DATETIME(6) NULL,\n",
            "    approval_status VARCHAR(32) NOT NULL DEFAULT 'pending',\n",
            1,
        )
        .replace(
            "    KEY idx_wisp_artifacts_owner_sha (employee_id, sha256),\n"
            "    KEY idx_wisp_artifacts_public (visibility, withdrawn_at, employee_id, updated_at)\n",
            "    KEY idx_wisp_artifacts_approval (approval_status, sensitivity_level, created_at),\n"
            "    KEY idx_wisp_artifacts_owner_sha (employee_id, sha256)\n",
            1,
        )
        .replace("    cited_artifact_ids_json JSON NULL,\n", "", 1)
        .replace(
            "    status VARCHAR(32) NOT NULL DEFAULT 'pending',\n",
            "    status VARCHAR(32) NOT NULL DEFAULT 'active',\n",
            1,
        )
        .replace(
            "    producer_agent VARCHAR(64) NOT NULL DEFAULT 'frozen_avatar',\n"
            "    priority TINYINT NOT NULL DEFAULT 50,\n"
            "    dedup_key VARCHAR(128) COLLATE utf8mb4_bin NULL,\n"
            "    remind_interval_hours INT NOT NULL DEFAULT 12,\n"
            "    max_reminders INT NOT NULL DEFAULT 3,\n"
            "    remind_count INT NOT NULL DEFAULT 0,\n"
            "    next_remind_at DATETIME(6) NULL,\n"
            "    last_reminded_at DATETIME(6) NULL,\n"
            "    last_wisp_updated_at DATETIME(6) NULL,\n"
            "    progress_notes_json JSON NULL,\n"
            "    resolution_summary TEXT NULL,\n",
            "",
            1,
        )
        .replace(
            "    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key),\n"
            "    KEY idx_wisp_guidance_box_inject (employee_id, status, next_remind_at, priority, created_at),\n"
            "    KEY idx_wisp_guidance_patrol (status, expires_at, next_remind_at),\n"
            "    KEY idx_wisp_guidance_dedup (employee_id, dedup_key, status)\n",
            "    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key)\n",
            1,
        )
    )
    assert "approval_status" in legacy_002
    assert "idx_wisp_artifacts_approval" in legacy_002
    assert "idx_wisp_work_notes_public" not in legacy_002
    assert "relative_path" not in legacy_002
    assert "uq_work_notes_emp_active_path" not in legacy_002
    assert "content TEXT NOT NULL" in legacy_002
    assert "wisp_external_references" not in legacy_002
    assert "wisp_chat_turn_citations" not in legacy_002
    assert "cited_artifact_ids_json" not in legacy_002
    assert "avatar_storage_uri" not in legacy_002
    assert "producer_agent" not in legacy_002
    assert "idx_wisp_guidance_box_inject" not in legacy_002
    assert "render_status" not in legacy_002
    assert "rendered_at" not in legacy_002
    mig_004_stmts = _load_migration_004_statements()
    mig_005_stmts = _load_migration_statements("005-citations-and-public-notes.sql")
    mig_006_stmts = _load_migration_statements("006-employee-avatars.sql")
    mig_007_stmts = _load_migration_statements("007-guidance-box.sql")
    mig_008_stmts = _load_migration_statements("008-drop-employee-avatars.sql")
    mig_009_stmts = _load_migration_statements("009-work-notes-filesystem.sql")
    mig_010_stmts = _load_migration_statements("010-artifact-rendered-pdf.sql")

    suffix = uuid.uuid4().hex[:8]
    db_init = f"wisp_test_p4_init_{suffix}"
    db_doc = f"wisp_test_p4_doc_{suffix}"
    db_mysql_py = f"wisp_test_p4_mpy_{suffix}"
    db_mig = f"wisp_test_p4_mig_{suffix}"
    temp_dbs = (db_init, db_doc, db_mysql_py, db_mig)

    conn = await asyncmy.connect(
        host=host,
        port=port,
        user="root",
        password=root_password,
        connect_timeout=5,
        autocommit=True,
    )
    created_dbs: list[str] = []
    try:
        async with conn.cursor() as cur:
            for db_name in temp_dbs:
                await cur.execute(
                    f"CREATE DATABASE `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
                )
                created_dbs.append(db_name)

            await cur.execute(f"USE `{db_init}`")
            for stmt in _split_sql_file_statements(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql_file_statements(sql_002):
                await cur.execute(stmt)

            await cur.execute(f"USE `{db_doc}`")
            for stmt in _split_sql_file_statements(schema_sql("mysql")):
                await cur.execute(stmt)
            for stmt in doc_blocks:
                await cur.execute(stmt)

            await cur.execute(f"USE `{db_mysql_py}`")
            for stmt in get_all_baseline_ddl_statements():
                await cur.execute(stmt)

            await cur.execute(f"USE `{db_mig}`")
            for stmt in _split_sql_file_statements(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql_file_statements(legacy_002):
                await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_004_stmts:
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_005_stmts:
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_006_stmts:
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_007_stmts:
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_008_stmts:
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_009_stmts:
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in mig_010_stmts:
                    await cur.execute(stmt)

            # 实机开发库 live_dev 暂处于历史迁移基线，严禁在测试中自动迁移或强断言等于 009/010；此处做四方临时库逐字一致校验。
            _ = live_db
            snapshots: dict[str, dict[str, str]] = {}
            for label, db_name in (
                ("init_001_002", db_init),
                ("schema_sql_doc", db_doc),
                ("mysql_py_baseline", db_mysql_py),
                ("legacy_plus_004x2_005x2_006x2_007x2_008x2_009x2_010x2", db_mig),
            ):
                await cur.execute(f"SHOW TABLES FROM `{db_name}`")
                tables = sorted(row[0] for row in await cur.fetchall())
                assert len(tables) == 16, f"{label} 表数量异常：{len(tables)} {tables}"
                assert set(tables) == EXPECTED_ALL_TABLES
                ddl_map: dict[str, str] = {}
                for tbl in tables:
                    await cur.execute(f"SHOW CREATE TABLE `{db_name}`.`{tbl}`")
                    ddl_map[tbl] = (await cur.fetchone())[1]
                snapshots[label] = ddl_map

            baseline = snapshots["init_001_002"]
            for label in (
                "schema_sql_doc",
                "mysql_py_baseline",
                "legacy_plus_004x2_005x2_006x2_007x2_008x2_009x2_010x2",
            ):
                assert set(snapshots[label].keys()) == set(baseline.keys()), label
                for tbl, expected_ddl in baseline.items():
                    assert snapshots[label][tbl] == expected_ddl, (
                        f"SHOW CREATE TABLE 不一致：{label} vs init_001_002 表 {tbl}"
                    )
    finally:
        try:
            if created_dbs:
                async with conn.cursor() as cur:
                    for db_name in created_dbs:
                        await cur.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
        finally:
            conn.close()


@pytest.mark.asyncio
async def test_resolve_relay_rejects_cited_artifact_ids_on_unsupported_actions(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """request_owner_review（普通/受限）与 close（未关闭/已关闭幂等快路径前）携带非空 cited_artifact_ids 一律硬拒绝且零变更零投递。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-rej-alice", display_name="甲", auth_subject="sub-ra", wisp_tree_id="tree-ra"
    )
    bob = await emp_repo.create(
        employee_id="emp-rej-bob", display_name="乙", auth_subject="sub-rb", wisp_tree_id="tree-rb"
    )

    policy = WispPolicySettings(max_hops=3, guidance_max_active=5)
    art_repo = ArtifactRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    art_svc = ArtifactService(art_repo, data_dir=tmp_path / "data", policy=policy)

    dispatched: list[str] = []

    async def _on_reply_receipt(_relay, _actor):
        dispatched.append("reply_receipt")
        return True

    async def _on_owner_notice(_relay):
        dispatched.append("owner_notice")
        return True

    async def _on_pending_review(_relay):
        dispatched.append("pending_review")

    relay_svc = RelayService(
        emp_repo,
        relay_repo,
        policy=policy,
        artifact_service=art_svc,
    )
    relay_svc.bind_callbacks(
        on_relay_reply_receipt=_on_reply_receipt,
        on_owner_direct_reply_notice=_on_owner_notice,
        on_pending_owner_review=_on_pending_review,
    )

    priv_bob = (
        await art_svc.upload_artifact(
            bob.employee_id,
            filename="bob_private.txt",
            content_bytes="乙的隐藏原件内容".encode("utf-8"),
            mime_type="text/plain",
            visibility="private",
        )
    ).artifact
    pub_bob = (
        await art_svc.upload_artifact(
            bob.employee_id,
            filename="bob_public.txt",
            content_bytes="乙的公开原件内容".encode("utf-8"),
            mime_type="text/plain",
            visibility="shareable",
        )
    ).artifact

    ask = await relay_repo.create_outbound(
        owner_employee_id=alice.employee_id,
        to_employee_id=bob.employee_id,
        intent="ask",
        summary="请核对进度",
    )
    assert ask.status == "waiting_reply" and ask.version == 1

    # 1. 普通 request_owner_review 携带 private 原件 -> 拒绝，状态/版本不变、零投递
    with pytest.raises(BusinessPolicyError) as exc1:
        await relay_svc.resolve_relay(
            bob.employee_id,
            relay_id=ask.relay_id,
            action="request_owner_review",
            cited_artifact_ids=[priv_bob.artifact_id],
        )
    assert exc1.value.code == "cited_artifacts_not_allowed_for_action"

    # 2. 受限 request_owner_review（service 层 + 工具执行器）携带 private 原件 -> 拒绝
    with pytest.raises(BusinessPolicyError) as exc2:
        await relay_svc.resolve_relay(
            bob.employee_id,
            relay_id=ask.relay_id,
            action="request_owner_review",
            cited_artifact_ids=[priv_bob.artifact_id],
            restricted_relay_id=ask.relay_id,
        )
    assert exc2.value.code == "cited_artifacts_not_allowed_for_action"

    restricted_tool = build_resolve_relay_tool(
        owner_employee_id=bob.employee_id,
        relay_service=relay_svc,
        restricted_relay_id=ask.relay_id,
    )
    tool_res = await restricted_tool.executor(
        restricted_tool.arguments_model(
            relay_id=ask.relay_id,
            action="request_owner_review",
            cited_artifact_ids=[priv_bob.artifact_id],
        )
    )
    assert tool_res.result.status == "failed"
    assert tool_res.result.tool_result["code"] == "cited_artifacts_not_allowed_for_action"

    # 3. close（未关闭）携带 private 原件 -> 拒绝
    with pytest.raises(BusinessPolicyError) as exc3:
        await relay_svc.resolve_relay(
            bob.employee_id,
            relay_id=ask.relay_id,
            action="close",
            cited_artifact_ids=[priv_bob.artifact_id],
        )
    assert exc3.value.code == "cited_artifacts_not_allowed_for_action"

    unchanged = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=ask.relay_id)
    assert unchanged is not None
    assert unchanged.status == "waiting_reply" and unchanged.version == 1
    assert unchanged.cited_artifact_ids == ()
    assert dispatched == []

    # 4. 正常关闭后，再次 close 携带非空 cited_artifact_ids（命中幂等快路径之前拦截）-> 依然拒绝且无新增投递
    closed_outcome = await relay_svc.resolve_relay(
        bob.employee_id,
        relay_id=ask.relay_id,
        action="close",
    )
    assert closed_outcome.relay.status == "closed"
    assert dispatched == ["reply_receipt"]
    dispatched.clear()

    with pytest.raises(BusinessPolicyError) as exc4:
        await relay_svc.resolve_relay(
            bob.employee_id,
            relay_id=ask.relay_id,
            action="close",
            cited_artifact_ids=[pub_bob.artifact_id],
        )
    assert exc4.value.code == "cited_artifacts_not_allowed_for_action"
    still_closed = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=ask.relay_id)
    assert still_closed is not None
    assert still_closed.status == "closed" and still_closed.version == closed_outcome.relay.version
    assert still_closed.cited_artifact_ids == ()
    assert dispatched == []
