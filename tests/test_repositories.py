"""5 张 wisp_* 业务表仓储与 agent-core MySQLStorage 同库共存隔离测试。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from agent_core.storage import Write

from app.infrastructure.mysql import MySQLResource
from app.model import (
    ConflictError,
    NotFoundError,
    PolicyViolationError,
    new_uuid_v4,
)
from app.repository import (
    ArtifactRepository,
    EmployeeRepository,
    GuidanceNoteRepository,
    RelayRepository,
    WorkNoteRepository,
)


async def _seed_two_employees(repo: EmployeeRepository) -> tuple[str, str]:
    emp_a = new_uuid_v4()
    emp_b = new_uuid_v4()
    await repo.create(
        employee_id=emp_a,
        display_name="张明",
        aliases=("老张", "Ming"),
        department="交付中心",
        title="项目经理",
        auth_subject=f"oidc|{emp_a}",
        wisp_tree_id=f"tree-{emp_a}",
    )
    await repo.create(
        employee_id=emp_b,
        display_name="李华",
        aliases=("Hua",),
        department="研发平台部",
        title="后端负责人",
        auth_subject=f"oidc|{emp_b}",
        wisp_tree_id=f"tree-{emp_b}",
    )
    return emp_a, emp_b


@pytest.mark.asyncio
async def test_mysql_storage_coexists_with_wisp_tables(isolated_mysql: MySQLResource) -> None:
    storage = isolated_mysql.storage
    assert storage is not None
    await storage.atomic(b"wisp-test-scope", [Write(key=b"k1", value={"ok": True}, expected=None)])
    rec = await storage.read(b"wisp-test-scope", b"k1")
    assert rec is not None and rec.value == {"ok": True}

    async with isolated_mysql.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SHOW TABLES")
            tables = {row[0] for row in await cur.fetchall()}
    assert tables == {
        "agent_core_schema",
        "file_notes",
        "memory",
        "records",
        "spaces",
        "wisp_artifacts",
        "wisp_chat_turn_citations",
        "wisp_employee_pins",
        "wisp_employees",
        "wisp_event_edges",
        "wisp_event_items",
        "wisp_events",
        "wisp_external_references",
        "wisp_guidance_notes",
        "wisp_relays",
        "wisp_work_notes",
    }


@pytest.mark.asyncio
async def test_employee_and_artifact_repositories(isolated_mysql: MySQLResource) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    art_repo = ArtifactRepository(isolated_mysql)
    emp_a, emp_b = await _seed_two_employees(emp_repo)

    # 唯一树/认证冲突
    with pytest.raises(ConflictError):
        await emp_repo.create(
            employee_id=new_uuid_v4(),
            display_name="重名",
            auth_subject=f"oidc|{emp_a}",
            wisp_tree_id=f"tree-{new_uuid_v4()}",
        )

    hits = await emp_repo.search_active_colleagues(query="Hua", exclude_employee_id=emp_a)
    assert [h.employee_id for h in hits] == [emp_b]

    await emp_repo.update_status(employee_id=emp_b, status="inactive")
    assert await emp_repo.search_active_colleagues(query="李华") == []
    await emp_repo.update_status(employee_id=emp_b, status="active")

    # 原件默认 private 隐藏、公开检索、透明度切换与跨人越权保护
    art = await art_repo.register(
        owner_employee_id=emp_a,
        storage_uri="local://sealed/demo.pdf",
        filename="demo.pdf",
        mime_type="application/pdf",
        size_bytes=1234,
        sha256="a" * 64,
    )
    assert art.visibility == "private"
    assert await art_repo.get_for_owner(owner_employee_id=emp_b, artifact_id=art.artifact_id) is None
    assert await art_repo.get_accessible_for_reader(reader_employee_id=emp_b, artifact_id=art.artifact_id) is None
    assert await art_repo.list_public(owner_employee_id=emp_a) == []

    # 跨人切换可见性必须失败且不改变原状态
    with pytest.raises(NotFoundError):
        await art_repo.update_visibility(
            owner_employee_id=emp_b,
            artifact_id=art.artifact_id,
            visibility="shareable",
        )
    still_private = await art_repo.get_for_owner(owner_employee_id=emp_a, artifact_id=art.artifact_id)
    assert still_private is not None and still_private.visibility == "private"

    shared = await art_repo.update_visibility(
        owner_employee_id=emp_a,
        artifact_id=art.artifact_id,
        visibility="shareable",
    )
    assert shared.visibility == "shareable"
    assert await art_repo.get_accessible_for_reader(reader_employee_id=emp_b, artifact_id=art.artifact_id) is not None
    assert [r.artifact_id for r in await art_repo.list_public(query="demo")] == [art.artifact_id]
    assert [r.artifact_id for r in await art_repo.list_public(owner_name=shared.owner_display_name)] == [art.artifact_id]

    reverted = await art_repo.update_visibility(
        owner_employee_id=emp_a,
        artifact_id=art.artifact_id,
        visibility="private",
    )
    assert reverted.visibility == "private"
    assert await art_repo.get_accessible_for_reader(reader_employee_id=emp_b, artifact_id=art.artifact_id) is None

    with pytest.raises(NotFoundError):
        await art_repo.mark_deleted(owner_employee_id=emp_b, artifact_id=art.artifact_id)
    w1, no_change1 = await art_repo.mark_deleted(owner_employee_id=emp_a, artifact_id=art.artifact_id)
    w2, no_change2 = await art_repo.mark_deleted(owner_employee_id=emp_a, artifact_id=art.artifact_id)
    assert not no_change1 and no_change2 and w1.withdrawn_at == w2.withdrawn_at
    assert await art_repo.get_for_owner(owner_employee_id=emp_a, artifact_id=art.artifact_id) is None
    with pytest.raises(NotFoundError):
        await art_repo.update_visibility(
            owner_employee_id=emp_a,
            artifact_id=art.artifact_id,
            visibility="shareable",
        )


@pytest.mark.asyncio
async def test_work_note_idempotency_correction_withdraw_and_optimistic_lock(
    isolated_mysql: MySQLResource,
) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    emp_a, emp_b = await _seed_two_employees(emp_repo)

    r1 = await note_repo.create_idempotent(
        owner_employee_id=emp_a,
        idempotency_key="idem-1",
        category="process",
        relative_path="ops/release.md",
        title="发版窗口",
        description="初始发版窗口周四晚上",
        sha256="a" * 64,
        size_bytes=30,
        line_count=1,
        tags=("发版",),
    )
    r2 = await note_repo.create_idempotent(
        owner_employee_id=emp_a,
        idempotency_key="idem-1",
        category="process",
        relative_path="ops/release.md",
        title="重复提交",
        description="重复提交",
        sha256="b" * 64,
        size_bytes=12,
        line_count=1,
    )
    assert not r1.deduplicated and r2.deduplicated
    assert r1.note.note_id == r2.note.note_id
    assert r1.note.visibility == "private"
    assert r1.note.relative_path == "ops/release.md"
    assert r1.note.content == ""

    # 同活跃路径唯一键冲突
    with pytest.raises(ConflictError) as dup_path_exc:
        await note_repo.create_idempotent(
            owner_employee_id=emp_a,
            idempotency_key="idem-dup-path",
            category="process",
            relative_path="ops/release.md",
            title="重名路径",
            description="重名路径",
            sha256="c" * 64,
            size_bytes=12,
            line_count=1,
        )
    assert dup_path_exc.value.code == "note_path_exists"

    # 跨员工不可见/不可改
    assert await note_repo.get_for_owner(owner_employee_id=emp_b, note_id=r1.note.note_id) is None
    with pytest.raises(NotFoundError):
        await note_repo.update_visibility(
            owner_employee_id=emp_b,
            note_id=r1.note.note_id,
            visibility="shareable",
            expected_version=1,
        )

    # 乐观锁冲突
    updated = await note_repo.update_visibility(
        owner_employee_id=emp_a,
        note_id=r1.note.note_id,
        visibility="shareable",
        expected_version=1,
    )
    assert updated.version == 2 and updated.visibility == "shareable"
    with pytest.raises(ConflictError):
        await note_repo.update_visibility(
            owner_employee_id=emp_a,
            note_id=r1.note.note_id,
            visibility="private",
            expected_version=1,
        )

    # 活文档原地更新（保留 note_id 与 relative_path，递增 version）
    edited = await note_repo.update_content_and_meta(
        owner_employee_id=emp_a,
        note_id=r1.note.note_id,
        expected_version=2,
        description="发版窗口改为每周四 20:00-21:00",
        sha256="d" * 64,
        size_bytes=36,
        line_count=2,
    )
    assert edited.note_id == r1.note.note_id
    assert edited.relative_path == "ops/release.md"
    assert edited.version == 3
    assert edited.description == "发版窗口改为每周四 20:00-21:00"
    assert edited.sha256 == "d" * 64 and edited.size_bytes == 36 and edited.line_count == 2
    listed = await note_repo.list_for_owner(owner_employee_id=emp_a)
    assert [n.note_id for n in listed] == [edited.note_id]

    # 撤回幂等，且撤回后 active_path 为 NULL 可复用同路径重新创建
    wd1 = await note_repo.withdraw(
        owner_employee_id=emp_a,
        note_id=edited.note_id,
        expected_version=3,
    )
    wd2 = await note_repo.withdraw(
        owner_employee_id=emp_a,
        note_id=edited.note_id,
        expected_version=3,
    )
    assert not wd1.no_change and wd2.no_change
    recreated = await note_repo.create_idempotent(
        owner_employee_id=emp_a,
        idempotency_key="idem-recreate-path",
        category="process",
        relative_path="ops/release.md",
        title="重建发版窗口",
        description="重建后可复用路径",
        sha256="e" * 64,
        size_bytes=24,
        line_count=1,
    )
    assert not recreated.deduplicated and recreated.note.note_id != edited.note_id


@pytest.mark.asyncio
async def test_relay_guards_cited_notes_and_concurrent_voice_claim(
    isolated_mysql: MySQLResource,
) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    note_repo = WorkNoteRepository(isolated_mysql)
    relay_repo = RelayRepository(isolated_mysql, max_hops=3)
    emp_a, emp_b = await _seed_two_employees(emp_repo)

    # 禁止 send_wisp_message 传入 reply/close 或非法 no_reply_needed 组合
    with pytest.raises(PolicyViolationError):
        await relay_repo.create_outbound(
            owner_employee_id=emp_a,
            to_employee_id=emp_b,
            intent="reply",  # type: ignore[arg-type]
            summary="绕过测试",
        )
    with pytest.raises(PolicyViolationError):
        await relay_repo.create_outbound(
            owner_employee_id=emp_a,
            to_employee_id=emp_b,
            intent="notify",
            summary="非法 notify",
            no_reply_needed=False,
        )

    # notify + no_reply_needed=True 直达 closed，且默认列表不返回
    notify_rec = await relay_repo.create_outbound(
        owner_employee_id=emp_a,
        to_employee_id=emp_b,
        intent="notify",
        summary="单向通知",
        no_reply_needed=True,
    )
    assert notify_rec.status == "closed"
    assert await relay_repo.list_for_owner(owner_employee_id=emp_b) == []
    closed_list = await relay_repo.list_for_owner(owner_employee_id=emp_b, status_filter="closed")
    assert [r.relay_id for r in closed_list] == [notify_rec.relay_id]

    # 方案 A cited_note_ids 门禁：拦截空、私密、已撤回、他人笔记
    priv = (
        await note_repo.create_idempotent(
            owner_employee_id=emp_b, idempotency_key="p1", category="fact", relative_path="relay/p1.md", title="私密", description="私密", sha256="1" * 64, size_bytes=6, line_count=1, visibility="private"
        )
    ).note
    other_share = (
        await note_repo.create_idempotent(
            owner_employee_id=emp_a, idempotency_key="o1", category="fact", relative_path="relay/o1.md", title="他人", description="他人", sha256="2" * 64, size_bytes=6, line_count=1, visibility="shareable"
        )
    ).note
    withdrawn_share = (
        await note_repo.create_idempotent(
            owner_employee_id=emp_b, idempotency_key="w1", category="fact", relative_path="relay/w1.md", title="已撤回", description="已撤回", sha256="3" * 64, size_bytes=9, line_count=1, visibility="shareable"
        )
    ).note
    await note_repo.withdraw(owner_employee_id=emp_b, note_id=withdrawn_share.note_id, expected_version=1)
    valid_share = (
        await note_repo.create_idempotent(
            owner_employee_id=emp_b, idempotency_key="v1", category="process", relative_path="relay/v1.md", title="有效共享", description="有效共享", sha256="4" * 64, size_bytes=12, line_count=1, visibility="shareable"
        )
    ).note

    ask1 = await relay_repo.create_outbound(
        owner_employee_id=emp_a, to_employee_id=emp_b, intent="ask", summary="请问发版窗口"
    )
    for bad_ids in [[], [priv.note_id], [other_share.note_id], [withdrawn_share.note_id]]:
        with pytest.raises(PolicyViolationError):
            await relay_repo.resolve_direct_reply(
                owner_employee_id=emp_b,
                relay_id=ask1.relay_id,
                expected_version=1,
                reply_summary="试图直答",
                cited_note_ids=bad_ids,
            )

    direct = await relay_repo.resolve_direct_reply(
        owner_employee_id=emp_b,
        relay_id=ask1.relay_id,
        expected_version=1,
        reply_summary="周四晚 20:00",
        cited_note_ids=[valid_share.note_id],
    )
    assert direct.status == "answered_direct" and direct.owner_notified_at is not None

    # 并发语音抢占：同 correlation_id 根行 + 追加跳行同时抢占，严格仅 1 个赢家
    root = await relay_repo.create_outbound(
        owner_employee_id=emp_a, to_employee_id=emp_b, intent="ask", summary="根问询"
    )
    hop2 = await relay_repo.create_outbound(
        owner_employee_id=emp_a,
        to_employee_id=emp_b,
        intent="handoff",
        summary="追加跟进",
        correlation_id=root.correlation_id,
        parent_relay_id=root.relay_id,
    )
    root_pending = await relay_repo.request_owner_review(
        owner_employee_id=emp_b, relay_id=root.relay_id, expected_version=1
    )
    hop2_pending = await relay_repo.request_owner_review(
        owner_employee_id=emp_b, relay_id=hop2.relay_id, expected_version=1
    )

    claims = await asyncio.gather(
        relay_repo.claim_voice_reminder(
            owner_employee_id=emp_b,
            correlation_id=root.correlation_id,
            relay_id=root_pending.relay_id,
            expected_version=root_pending.version,
        ),
        relay_repo.claim_voice_reminder(
            owner_employee_id=emp_b,
            correlation_id=root.correlation_id,
            relay_id=hop2_pending.relay_id,
            expected_version=hop2_pending.version,
        ),
        relay_repo.claim_voice_reminder(
            owner_employee_id=emp_b,
            correlation_id=root.correlation_id,
            relay_id=root_pending.relay_id,
            expected_version=root_pending.version,
        ),
    )
    winners = [c for c in claims if c.claimed]
    assert len(winners) == 1, f"期望唯一赢家，实际 {claims}"

    # voice_dnd=1 时阻止抢占
    dnd_root = await relay_repo.create_outbound(
        owner_employee_id=emp_a, to_employee_id=emp_b, intent="ask", summary="免打扰测试"
    )
    dnd_pending = await relay_repo.request_owner_review(
        owner_employee_id=emp_b, relay_id=dnd_root.relay_id, expected_version=1
    )
    await emp_repo.set_voice_dnd(owner_employee_id=emp_b, voice_dnd=True)
    dnd_claim = await relay_repo.claim_voice_reminder(
        owner_employee_id=emp_b,
        correlation_id=dnd_root.correlation_id,
        relay_id=dnd_pending.relay_id,
        expected_version=dnd_pending.version,
    )
    assert not dnd_claim.claimed and dnd_claim.reason == "employee_dnd_or_inactive"

    # 确认后回复：拦截第三人/不存在笔记；允许本人 private 笔记；幂等关闭
    emp_c = new_uuid_v4()
    await emp_repo.create(
        employee_id=emp_c,
        display_name="王五",
        auth_subject=f"oidc|{emp_c}",
        wisp_tree_id=f"tree-{emp_c}",
    )
    # 非参与方用他人 parent_relay_id 搭配错误/真实 correlation_id 均返回统一 NotFoundError
    with pytest.raises(NotFoundError) as exc_wrong_corr:
        await relay_repo.create_outbound(
            owner_employee_id=emp_c,
            to_employee_id=emp_a,
            intent="ask",
            summary="探测错误 corr",
            parent_relay_id=dnd_root.relay_id,
            correlation_id=new_uuid_v4(),
        )
    with pytest.raises(NotFoundError) as exc_real_corr:
        await relay_repo.create_outbound(
            owner_employee_id=emp_c,
            to_employee_id=emp_a,
            intent="ask",
            summary="探测真实 corr",
            parent_relay_id=dnd_root.relay_id,
            correlation_id=dnd_root.correlation_id,
        )
    assert exc_wrong_corr.value.code == exc_real_corr.value.code == "parent_relay_not_found"

    third_party_note = (
        await note_repo.create_idempotent(
            owner_employee_id=emp_c, idempotency_key="c1", category="fact", relative_path="relay/c1.md", title="第三人笔记", description="第三人笔记", sha256="5" * 64, size_bytes=15, line_count=1, visibility="shareable"
        )
    ).note
    for bad_confirm_ids in ([third_party_note.note_id], [new_uuid_v4()]):
        with pytest.raises(PolicyViolationError):
            await relay_repo.resolve_after_owner_confirm(
                owner_employee_id=emp_b,
                relay_id=dnd_pending.relay_id,
                expected_version=dnd_pending.version,
                reply_summary="非法引用",
                cited_note_ids=bad_confirm_ids,
            )
    still_review = await relay_repo.get_for_owner(owner_employee_id=emp_b, relay_id=dnd_pending.relay_id)
    assert still_review is not None and still_review.status == "pending_owner_review"

    confirmed = await relay_repo.resolve_after_owner_confirm(
        owner_employee_id=emp_b,
        relay_id=dnd_pending.relay_id,
        expected_version=dnd_pending.version,
        reply_summary="已获主人确认",
        cited_note_ids=[priv.note_id],
    )
    assert confirmed.status == "answered_confirmed" and confirmed.cited_note_ids == (priv.note_id,)
    c1 = await relay_repo.close(owner_employee_id=emp_a, relay_id=confirmed.relay_id, expected_version=confirmed.version)
    c2 = await relay_repo.close(owner_employee_id=emp_a, relay_id=confirmed.relay_id, expected_version=confirmed.version)
    assert not c1.no_change and c2.no_change and c1.relay.status == "closed"


@pytest.mark.asyncio
async def test_guidance_note_limit_expiry_and_optimistic_lock(isolated_mysql: MySQLResource) -> None:
    emp_repo = EmployeeRepository(isolated_mysql)
    g_repo = GuidanceNoteRepository(isolated_mysql, max_active=2)
    emp_a, emp_b = await _seed_two_employees(emp_repo)

    # 过期小纸条不占活跃名额且不返回
    await g_repo.leave_note(
        owner_employee_id=emp_a,
        topic="过期话题",
        guidance_text="不应出现",
        expires_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    g1 = await g_repo.leave_note(owner_employee_id=emp_a, topic="话题1", guidance_text="提示1")
    g2 = await g_repo.leave_note(owner_employee_id=emp_a, topic="话题2", guidance_text="提示2")
    with pytest.raises(PolicyViolationError):
        await g_repo.leave_note(owner_employee_id=emp_a, topic="话题3", guidance_text="超限")

    active_a = await g_repo.list_active_for_owner(owner_employee_id=emp_a)
    assert [g.guidance_id for g in active_a] == [g1.guidance_id, g2.guidance_id]
    assert await g_repo.list_active_for_owner(owner_employee_id=emp_b) == []

    # 越权与乐观锁
    with pytest.raises(NotFoundError):
        await g_repo.mark_consumed(owner_employee_id=emp_b, guidance_id=g1.guidance_id, expected_version=1)
    consumed = await g_repo.mark_consumed(owner_employee_id=emp_a, guidance_id=g1.guidance_id, expected_version=1)
    assert consumed.status == "done" and consumed.consumed_at is not None and consumed.version == 2
    with pytest.raises(PolicyViolationError):
        await g_repo.mark_dismissed(owner_employee_id=emp_a, guidance_id=g1.guidance_id, expected_version=2)

    dismissed = await g_repo.mark_dismissed(owner_employee_id=emp_a, guidance_id=g2.guidance_id, expected_version=1)
    assert dismissed.status == "failed" and dismissed.consumed_at is not None
    assert await g_repo.list_active_for_owner(owner_employee_id=emp_a) == []


@pytest.mark.asyncio
async def test_guidance_note_concurrent_cross_and_same_employee(
    isolated_mysql: MySQLResource,
) -> None:
    """回归：空表 + REPEATABLE READ + 预热 6 连接下，6 名不同员工并发 0 死锁；同员工严守 max_active。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    g_repo = GuidanceNoteRepository(isolated_mysql, max_active=2)
    emp_ids: list[str] = []
    for idx in range(6):
        eid = new_uuid_v4()
        await emp_repo.create(
            employee_id=eid,
            display_name=f"员工{idx}",
            auth_subject=f"oidc|{eid}",
            wisp_tree_id=f"tree-{eid}",
        )
        emp_ids.append(eid)

    cross_results = await asyncio.gather(
        *[
            g_repo.leave_note(
                owner_employee_id=eid,
                topic=f"跨员工话题{i}",
                guidance_text=f"提示{i}",
            )
            for i, eid in enumerate(emp_ids)
        ],
        return_exceptions=True,
    )
    assert all(not isinstance(r, BaseException) for r in cross_results), f"跨员工并发异常：{cross_results}"

    # 同一新员工并发留 6 条，严守 max_active=2 且 0 死锁
    solo_eid = new_uuid_v4()
    await emp_repo.create(
        employee_id=solo_eid,
        display_name="并发上限测试员",
        auth_subject=f"oidc|{solo_eid}",
        wisp_tree_id=f"tree-{solo_eid}",
    )
    same_results = await asyncio.gather(
        *[
            g_repo.leave_note(
                owner_employee_id=solo_eid,
                topic=f"同员工话题{i}",
                guidance_text=f"提示{i}",
            )
            for i in range(6)
        ],
        return_exceptions=True,
    )
    ok = [r for r in same_results if not isinstance(r, BaseException)]
    limited = [r for r in same_results if isinstance(r, PolicyViolationError)]
    others = [r for r in same_results if isinstance(r, BaseException) and not isinstance(r, PolicyViolationError)]
    assert not others, f"同员工并发出现非预期异常：{others}"
    assert len(ok) == 2 and len(limited) == 4
