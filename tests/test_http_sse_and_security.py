"""HTTP/SSE 路由、Redis 会话认证、原件透明度/物理删除、纠偏冲突脱敏与断点续传集成测试。"""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.work_note import WorkNoteService
from app.service.auth import RedisSessionStore
from tests.fakes import FakeChatProvider, FakeHyMemoryClient, make_fake_hy_memory_factory, make_finish_completion

_SECRET = "t012-integration-secret-key-min-32-chars"
_API = "/artisan-engine/wisp/api"


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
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
            voice_proactive_enabled=True,
            voice_cooldown_seconds=5,
            guidance_max_active=5,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )


@pytest.mark.asyncio
async def test_http_auth_sse_upload_visibility_and_conflict_sanitization(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)

    alice = await emp_repo.create(
        employee_id="emp-h-alice",
        display_name="Alice",
        auth_subject="sub-alice-h",
        wisp_tree_id="tree-h-alice",
    )
    bob = await emp_repo.create(
        employee_id="emp-h-bob",
        display_name="Bob",
        auth_subject="sub-bob-h",
        wisp_tree_id="tree-h-bob",
    )
    inactive = await emp_repo.create(
        employee_id="emp-h-inactive",
        display_name="Inactive",
        auth_subject="sub-inactive",
        wisp_tree_id="tree-h-inactive",
        status="inactive",
    )

    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_token, *_ = await sessions.create(
        employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin"
    )
    bob_token, *_ = await sessions.create(
        employee_id=bob.employee_id, auth_subject=bob.auth_subject, provider="web_pin"
    )
    inactive_token, *_ = await sessions.create(
        employee_id=inactive.employee_id, auth_subject=inactive.auth_subject, provider="web_pin"
    )
    expired_token = "nonexistent-or-expired-opaque-session-token"

    chat = FakeChatProvider([make_finish_completion("你好，这里是灵犀 SSE 流回复。")])
    hm = FakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(hm),
    )

    with TestClient(app) as client:
        # 1. 健康探针无须认证
        assert client.get("/health").status_code == 200
        assert client.get(f"{_API}/health").status_code == 200

        # 2. 认证拦截与伪造 Header 忽略
        assert client.get(f"{_API}/work-notes").status_code == 401
        assert client.get(
            f"{_API}/work-notes",
            headers={"Authorization": f"Bearer {expired_token}"},
        ).status_code == 401
        assert client.get(
            f"{_API}/work-notes",
            headers={"X-Employee-Id": alice.employee_id, "X-Role": "approver"},
        ).status_code == 401
        assert client.get(
            f"{_API}/work-notes",
            headers={"Authorization": f"Bearer {inactive_token}"},
        ).status_code == 403

        alice_headers = {"Authorization": f"Bearer {alice_token}"}
        bob_headers = {"Authorization": f"Bearer {bob_token}"}

        # 3. 文件上传默认 private -> 本人切换 shareable -> 旧 /approval 与 /withdraw 返回 404
        up = client.post(
            f"{_API}/artifacts/upload",
            headers=alice_headers,
            files={"file": ("brief.txt", "项目简报正文".encode("utf-8"), "text/plain")},
        )
        assert up.status_code == 201, up.text
        up_data = up.json()
        aid = up_data["artifact"]["artifact_id"]
        assert up_data["artifact"]["visibility"] == "private"
        assert up_data["artifact"]["owner_employee_id"] == alice.employee_id
        assert up_data["artifact"]["owner_display_name"] == "Alice"
        assert "approval_status" not in up_data["artifact"]
        assert up_data["attachment_type"] is None
        assert "private" in up_data["supplemental_entry"]

        assert (
            client.post(
                f"{_API}/artifacts/{aid}/approval",
                headers=bob_headers,
                json={"owner_employee_id": alice.employee_id, "target_status": "approved"},
            ).status_code
            == 404
        )
        assert (
            client.post(f"{_API}/artifacts/{aid}/withdraw", headers=alice_headers).status_code
            == 404
        )

        # 他人无法切换可见性
        assert (
            client.patch(
                f"{_API}/artifacts/{aid}/visibility",
                headers=bob_headers,
                json={"visibility": "shareable"},
            ).status_code
            == 404
        )
        # 本人切换公开
        vis_art = client.patch(
            f"{_API}/artifacts/{aid}/visibility",
            headers=alice_headers,
            json={"visibility": "shareable"},
        )
        assert vis_art.status_code == 200
        assert vis_art.json()["visibility"] == "shareable"

        # 4. 对话 SSE 流 + 断点续传 + 跨员工读取 404
        with client.stream(
            "POST",
            f"{_API}/chat/stream",
            headers=alice_headers,
            json={"message": "帮我确认下简报", "channel": "text", "artifact_ids": [aid]},
        ) as resp:
            assert resp.status_code == 200
            assert "text/event-stream" in resp.headers["content-type"]
            body = "".join(resp.iter_text())
        assert "task.completed" in body
        assert "灵犀 SSE 流回复" in body

        tree_resp = client.get(f"{_API}/chat/tree", headers=alice_headers)
        assert tree_resp.status_code == 200
        task_id = tree_resp.json()["head"]
        assert task_id

        with client.stream(
            "GET",
            f"{_API}/chat/tasks/{task_id}/stream?after_sequence=0",
            headers=alice_headers,
        ) as res_stream:
            assert res_stream.status_code == 200
            assert "task.completed" in "".join(res_stream.iter_text())

        assert client.get(
            f"{_API}/chat/tasks/{task_id}/stream",
            headers=bob_headers,
        ).status_code == 404

        # 5. 工作笔记活文档纠偏与版本冲突脱敏返回 409（严禁透出 IntegrityError / Duplicate entry / SQL）
        note_svc = WorkNoteService(note_repo, data_dir=tmp_path / "data")
        n1 = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="security/note-1.md",
                description="笔记一",
                content="笔记一",
                category="fact",
                idempotency_key="dup-key-existing",
            )
        ).note
        n2 = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="security/note-2.md",
                description="笔记二",
                content="笔记二",
                category="fact",
                idempotency_key="other-key-2",
            )
        ).note
        updated_ok = client.post(
            f"{_API}/work-notes/{n2.note_id}/correct",
            headers=alice_headers,
            json={
                "corrected_content": "活文档原地更新正文",
                "expected_version": n2.version,
            },
        )
        assert updated_ok.status_code == 200
        assert updated_ok.json()["new_note"]["note_id"] == n2.note_id
        assert updated_ok.json()["new_note"]["version"] == n2.version + 1
        assert updated_ok.json()["new_note"]["relative_path"] == "security/note-2.md"

        conflict = client.post(
            f"{_API}/work-notes/{n2.note_id}/correct",
            headers=alice_headers,
            json={
                "corrected_content": "过期版本覆写尝试",
                "expected_version": n2.version,
            },
        )
        assert conflict.status_code == 409
        payload_text = conflict.text
        assert "IntegrityError" not in payload_text
        assert "Duplicate entry" not in payload_text
        assert "SELECT" not in payload_text
        assert conflict.json()["code"] == "note_version_conflict"

        # 6. 可见性切换与撤回
        vis = client.patch(
            f"{_API}/work-notes/{n1.note_id}/visibility",
            headers=alice_headers,
            json={"visibility": "shareable", "expected_version": n1.version},
        )
        assert vis.status_code == 200 and vis.json()["visibility"] == "shareable"

        wd = client.post(
            f"{_API}/work-notes/{n1.note_id}/withdraw",
            headers=alice_headers,
            json={"expected_version": vis.json()["version"]},
        )
        assert wd.status_code == 200 and wd.json()["no_change"] is False

        # 7. 协同列表（默认排除 closed，显式 status_filter=closed 可查）与关闭
        r_notify = await relay_repo.create_outbound(
            owner_employee_id=bob.employee_id,
            to_employee_id=alice.employee_id,
            intent="notify",
            summary="已关闭通知测试",
            no_reply_needed=True,
        )
        default_list = client.get(f"{_API}/relays", headers=alice_headers)
        assert default_list.status_code == 200
        assert all(it["relay_id"] != r_notify.relay_id for it in default_list.json())

        closed_list = client.get(f"{_API}/relays?status_filter=closed", headers=alice_headers)
        assert closed_list.status_code == 200
        assert any(it["relay_id"] == r_notify.relay_id for it in closed_list.json())

        # 8. 已下线的 guidance-notes 与旧原件审批/撤回接口均返回 404 且不在 OpenAPI 暴露
        assert client.get(f"{_API}/guidance-notes", headers=alice_headers).status_code == 404
        assert (
            client.post(
                f"{_API}/guidance-notes/00000000-0000-4000-8000-000000000001/dismiss",
                headers=alice_headers,
                json={"expected_version": 1},
            ).status_code
            == 404
        )

        # 9. OpenAPI 无 /dev 前缀、无旧接口与旧字段
        schema = client.get("/openapi.json").json()
        raw_schema = str(schema)
        assert all("/dev/" not in path for path in schema["paths"])
        assert not any("guidance-notes" in path for path in schema["paths"])
        assert not any(path.endswith("/approval") for path in schema["paths"])
        assert not any(path.startswith(f"{_API}/artifacts/") and path.endswith("/withdraw") for path in schema["paths"])
        assert "approval_status" not in raw_schema
        assert "is_approver" not in raw_schema
