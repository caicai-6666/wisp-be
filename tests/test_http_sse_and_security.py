"""HTTP/SSE 路由、HS256 认证、审批白名单、纠偏冲突脱敏与断点续传集成测试。"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings, load_settings
from app.config.app import AppSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import MySQLResource
from app.main import create_app
from app.repository.employee import EmployeeRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.auth import issue_access_token
from tests.fakes import FakeChatProvider, FakeHyMemoryClient, make_fake_hy_memory_factory, make_finish_completion

_SECRET = "t012-integration-secret-key-min-32-chars"
_API = "/artisan-engine/wisp/api"


def _make_settings(mysql: MySQLResource, tmp_path: Path, *, approvers: tuple[str, ...] = ("sub-approver",)) -> Settings:
    base = load_settings()
    return Settings(
        app=AppSettings(
            data_dir=tmp_path / "data",
            path_prefix=_API,
            auth_secret_key=_SECRET,
            access_token_expire_minutes=60,
        ),
        mysql=mysql.settings,
        wisp=WispPolicySettings(
            max_hops=3,
            voice_proactive_enabled=True,
            voice_cooldown_seconds=5,
            guidance_max_active=5,
            approver_auth_subjects=approvers,
        ),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )


@pytest.mark.asyncio
async def test_http_auth_sse_upload_approval_and_conflict_sanitization(
    isolated_mysql: MySQLResource,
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
    approver = await emp_repo.create(
        employee_id="emp-h-approver",
        display_name="Approver",
        auth_subject="sub-approver",
        wisp_tree_id="tree-h-approver",
    )
    inactive = await emp_repo.create(
        employee_id="emp-h-inactive",
        display_name="Inactive",
        auth_subject="sub-inactive",
        wisp_tree_id="tree-h-inactive",
        status="inactive",
    )

    alice_token = issue_access_token(auth_subject=alice.auth_subject, secret_key=_SECRET)
    approver_token = issue_access_token(auth_subject=approver.auth_subject, secret_key=_SECRET)
    inactive_token = issue_access_token(auth_subject=inactive.auth_subject, secret_key=_SECRET)
    expired_token = issue_access_token(
        auth_subject=alice.auth_subject,
        secret_key=_SECRET,
        now_ts=int(time.time()) - 7200,
    )

    chat = FakeChatProvider([make_finish_completion("你好，这里是灵犀 SSE 流回复。")])
    hm = FakeHyMemoryClient()
    app = create_app(
        settings=_make_settings(isolated_mysql, tmp_path),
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
        approver_headers = {"Authorization": f"Bearer {approver_token}"}

        # 3. 文件上传 + 默认 pending + 非审批人拒绝(403) + 白名单审批人通过(200)
        up = client.post(
            f"{_API}/artifacts/upload",
            headers=alice_headers,
            files={"file": ("brief.txt", "项目简报正文".encode("utf-8"), "text/plain")},
        )
        assert up.status_code == 201, up.text
        up_data = up.json()
        aid = up_data["artifact"]["artifact_id"]
        assert up_data["artifact"]["approval_status"] == "pending"
        assert up_data["attachment_type"] is None
        assert "pending" in up_data["supplemental_entry"]

        deny = client.post(
            f"{_API}/artifacts/{aid}/approval",
            headers={**alice_headers, "X-Role": "admin", "X-Approver": "true"},
            json={"owner_employee_id": alice.employee_id, "target_status": "approved"},
        )
        assert deny.status_code == 403
        assert deny.json()["code"] == "approver_required"

        ok_approve = client.post(
            f"{_API}/artifacts/{aid}/approval",
            headers=approver_headers,
            json={"owner_employee_id": alice.employee_id, "target_status": "approved"},
        )
        assert ok_approve.status_code == 200
        assert ok_approve.json()["approval_status"] == "approved"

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
            headers=approver_headers,
        ).status_code == 404

        # 5. 工作笔记纠偏幂等键冲突脱敏返回 409（严禁透出 IntegrityError / Duplicate entry）
        n1 = (
            await note_repo.create_idempotent(
                owner_employee_id=alice.employee_id,
                idempotency_key="dup-key-existing",
                category="fact",
                content="笔记一",
            )
        ).note
        n2 = (
            await note_repo.create_idempotent(
                owner_employee_id=alice.employee_id,
                idempotency_key="other-key-2",
                category="fact",
                content="笔记二",
            )
        ).note
        conflict = client.post(
            f"{_API}/work-notes/{n2.note_id}/correct",
            headers=alice_headers,
            json={
                "corrected_content": "尝试复用幂等键",
                "expected_version": n2.version,
                "idempotency_key": "dup-key-existing",
            },
        )
        assert conflict.status_code == 409
        payload_text = conflict.text
        assert "IntegrityError" not in payload_text
        assert "Duplicate entry" not in payload_text
        assert "SELECT" not in payload_text
        assert conflict.json()["code"] == "note_idempotency_conflict"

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
            owner_employee_id=approver.employee_id,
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

        # 8. OpenAPI 无 /dev 前缀
        schema = client.get("/openapi.json").json()
        assert all("/dev/" not in path for path in schema["paths"])
