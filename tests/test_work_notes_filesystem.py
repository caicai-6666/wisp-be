"""T-054 专项离线回归测试：个人 Markdown 工作笔记文件系统 6 大维度全覆盖。

覆盖维度：
1. 迁移 009 幂等回填与四方 16 表 SHOW CREATE TABLE 逐字一致（仅隔离 wisp_test_m009_* 临时库，绝不动实机 wisp 库）。
2. 路径沙盒校验、符号链接逃逸（读/写/移动/删除）与字节/文件数限额攻防。
3. 组一 6 工具 CRUD、全 6 模式编辑、乐观锁、move 保 note_id、delete 墓碑清理与搜索隔离。
4. 单文件可见性默认 private 与全入口（create/edit/update_meta/set_visibility）防泄守卫。
5. 受限评估器、冻结分身、relay_miner 防抄、HTTP 全链路与工具 Schema 校验。
6. 盘库事务提交失败回滚一致性及仓内 data/work_notes/ 零污染核验。
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import asyncmy
import pytest
from agent_core import schema_sql
from httpx import ASGITransport, AsyncClient

from app.agent.relay_miner.tool import TraceDecision, build_relay_tracer_tools
from app.agent.wisp import WispAgentManager
from app.agent.wisp.tool import (
    build_foreground_wisp_tools,
    build_frozen_avatar_custom_tools,
    build_restricted_relay_eval_tools,
)
from app.agent.wisp.tool.notes import build_group1_tools
from app.config import PROJECT_ROOT, Settings, load_raw_env
from app.config.app import AppSettings
from app.config.auth import AuthSettings
from app.config.llm import LLMSettings
from app.config.wisp import HyMemorySettings, WispPolicySettings
from app.infrastructure.mysql import (
    EXPECTED_ALL_TABLES,
    MySQLResource,
    get_all_baseline_ddl_statements,
)
from app.infrastructure.redis import RedisResource
from app.main import create_app
from app.repository.artifact import ArtifactRepository
from app.repository.employee import EmployeeRepository
from app.repository.event import EventRepository
from app.repository.guidance_note import GuidanceNoteRepository
from app.repository.reference import ExternalReferenceRepository
from app.repository.relay import RelayRepository
from app.repository.work_note import WorkNoteRepository
from app.service.artifact import ArtifactService
from app.service.auth import RedisSessionStore
from app.service.errors import BusinessConflictError, BusinessPolicyError, InvalidInputError
from app.service.event import EventService
from app.service.guidance_note import GuidanceNoteService
from app.service.relay import RelayService
from app.service.work_note import WorkNoteService, normalize_dir_prefix, normalize_relative_path
from app.tool import validate_tool_schemas
from tests.fakes import (
    FakeChatProvider,
    FakeHyMemoryClient,
    make_fake_hy_memory_factory,
    make_finish_completion,
    make_tool_call_completion,
)

_API = "/artisan-engine/wisp/api"
_SECRET = "t054-work-notes-filesystem-secret-32b"


def _split_sql_file_statements(sql_text: str) -> list[str]:
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def _make_settings(
    mysql: MySQLResource,
    redis: RedisResource,
    tmp_path: Path,
    *,
    policy: WispPolicySettings | None = None,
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
        wisp=policy or WispPolicySettings(max_hops=3, guidance_max_active=5),
        hy_memory=HyMemorySettings(storage_dir=tmp_path / "hm"),
        llm=LLMSettings(),
    )


def _tool_map(tools: tuple[Any, ...]) -> dict[str, Any]:
    return {t.name: t for t in tools}


async def _call_tool(tool: Any, **kwargs: Any) -> Any:
    args = tool.arguments_model.model_validate(kwargs)
    execution = await tool.executor(args)
    for hook in tool.hooks:
        execution = await hook(args, execution, None)
    return execution


def _make_services(
    db: MySQLResource,
    tmp_path: Path,
    *,
    policy: WispPolicySettings | None = None,
) -> dict[str, Any]:
    eff_policy = policy or WispPolicySettings(max_hops=3, guidance_max_active=5)
    emp_repo = EmployeeRepository(db)
    art_repo = ArtifactRepository(db)
    note_repo = WorkNoteRepository(db)
    relay_repo = RelayRepository(db, max_hops=eff_policy.max_hops)
    guide_repo = GuidanceNoteRepository(db, max_active=eff_policy.guidance_max_active)
    ref_repo = ExternalReferenceRepository(db)
    event_repo = EventRepository(db)
    data_dir = tmp_path / "data"
    art_svc = ArtifactService(art_repo, data_dir=data_dir, policy=eff_policy)
    note_svc = WorkNoteService(
        note_repo,
        data_dir=data_dir,
        policy=eff_policy,
        artifact_service=art_svc,
    )
    relay_svc = RelayService(
        emp_repo,
        relay_repo,
        policy=eff_policy,
        artifact_service=art_svc,
    )
    guide_svc = GuidanceNoteService(guide_repo)
    event_svc = EventService(event_repo)
    return {
        "policy": eff_policy,
        "data_dir": data_dir,
        "emp_repo": emp_repo,
        "art_repo": art_repo,
        "note_repo": note_repo,
        "relay_repo": relay_repo,
        "guide_repo": guide_repo,
        "ref_repo": ref_repo,
        "event_repo": event_repo,
        "art_svc": art_svc,
        "note_svc": note_svc,
        "relay_svc": relay_svc,
        "guide_svc": guide_svc,
        "event_svc": event_svc,
    }


def _build_pre_009_schema_sql(sql_002: str) -> str:
    """将最新 002-wisp-schema.sql 精确还原为迁移 009/010 之前的旧表结构（wisp_work_notes 含 content 列、wisp_artifacts 不含 010 渲染列）。"""
    new_block = (
        "    relative_path VARCHAR(512) NOT NULL,\n"
        "    active_path VARCHAR(512) GENERATED ALWAYS AS (IF(withdrawn_at IS NULL, relative_path, NULL)) STORED,\n"
        "    title VARCHAR(200) NOT NULL DEFAULT '',\n"
        "    description VARCHAR(500) NOT NULL DEFAULT '',\n"
        "    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '',\n"
        "    size_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,\n"
        "    line_count INT UNSIGNED NOT NULL DEFAULT 0,\n"
    )
    old_block = "    content TEXT NOT NULL,\n"
    assert new_block in sql_002, "未能在 002-wisp-schema.sql 中找到 009 新增列片段"
    reverted = sql_002.replace(new_block, old_block, 1)
    idx_line = "    UNIQUE KEY uq_work_notes_emp_active_path (employee_id, active_path),\n"
    assert idx_line in reverted, "未能在 002-wisp-schema.sql 中找到 uq_work_notes_emp_active_path"
    reverted = reverted.replace(idx_line, "", 1)
    render_block = (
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
    assert render_block in reverted, "未能在 002-wisp-schema.sql 中找到 010 新增渲染列片段"
    return reverted.replace(render_block, "", 1)


def _expected_009_backfill(raw_content: str) -> tuple[str, str, str, int, int]:
    raw_bytes = raw_content.encode("utf-8")
    first_line = raw_content.replace("\r", "").split("\n", 1)[0]
    title = first_line[:200]
    description = raw_content.replace("\r", " ").replace("\n", " ").strip()[:500]
    sha256_hex = hashlib.sha256(raw_bytes).hexdigest()
    size_bytes = len(raw_bytes)
    line_count = 0 if size_bytes == 0 else raw_content.count("\n") + 1
    return title, description, sha256_hex, size_bytes, line_count


# ---------------------------------------------------------------------------
# 1. 迁移 009 幂等回填与四方 16 表 SHOW CREATE TABLE 逐字一致
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_migration_009_idempotent_backfill_and_four_way_16_table_parity() -> None:
    """隔离 wisp_test_m009_* 临时库验证 009 连跑 2 次幂等回填及四方 16 表 DDL 逐字一致。"""
    raw = load_raw_env()
    host = raw.get("MYSQL_HOST") or "127.0.0.1"
    port = int(raw.get("MYSQL_PORT") or 10306)
    root_password = raw.get("MYSQL_ROOT_PASSWORD") or ""
    assert root_password, "本机 .env 缺少 MYSQL_ROOT_PASSWORD"

    init_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "init"
    mig_dir = PROJECT_ROOT.parent / "wisp-deploy" / "mysql" / "migrations"
    sql_001 = (init_dir / "001-agent-core-schema.sql").read_text(encoding="utf-8")
    sql_002 = (init_dir / "002-wisp-schema.sql").read_text(encoding="utf-8")
    mig_009 = (mig_dir / "009-work-notes-filesystem.sql").read_text(encoding="utf-8")
    mig_010 = (mig_dir / "010-artifact-rendered-pdf.sql").read_text(encoding="utf-8")
    schema_md = (PROJECT_ROOT / "description" / "architecture" / "data" / "wisp-mysql-schema.md").read_text(
        encoding="utf-8"
    )
    doc_blocks = [b.strip().rstrip(";") for b in re.findall(r"```sql\n(.*?)```", schema_md, re.S)]
    assert len(doc_blocks) == 11

    pre_009_002 = _build_pre_009_schema_sql(sql_002)

    suffix = uuid.uuid4().hex[:8]
    db_init = f"wisp_test_m009_init_{suffix}"
    db_doc = f"wisp_test_m009_doc_{suffix}"
    db_mpy = f"wisp_test_m009_mpy_{suffix}"
    db_mig = f"wisp_test_m009_mig_{suffix}"
    temp_dbs = (db_init, db_doc, db_mpy, db_mig)

    note_zh = str(uuid.uuid4())
    note_crlf_wd = str(uuid.uuid4())
    note_empty = str(uuid.uuid4())
    note_long = str(uuid.uuid4())
    legacy_rows = [
        (note_zh, "emp-m009", "idem-zh", "fact", "# 季度预算对齐\n第二行包含多字节中文字符\n第三行收尾", None),
        (note_crlf_wd, "emp-m009", "idem-crlf", "process", "CRLF首行标题\r\n第二行内容\r\n第三行结束", "2026-12-20 08:30:00.000000"),
        (note_empty, "emp-m009", "idem-empty", "other", "", None),
        (note_long, "emp-m009", "idem-long", "knowhow", "超长标题段" * 60 + "\n" + "超长正文摘要片段" * 100, None),
    ]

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

            # 1) 001 + 002
            await cur.execute(f"USE `{db_init}`")
            for stmt in _split_sql_file_statements(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql_file_statements(sql_002):
                await cur.execute(stmt)

            # 2) schema_sql + wisp-mysql-schema.md
            await cur.execute(f"USE `{db_doc}`")
            for stmt in _split_sql_file_statements(schema_sql("mysql")):
                await cur.execute(stmt)
            for stmt in doc_blocks:
                await cur.execute(stmt)

            # 3) mysql.py WISP_SCHEMA_DDL_STATEMENTS
            await cur.execute(f"USE `{db_mpy}`")
            for stmt in get_all_baseline_ddl_statements():
                await cur.execute(stmt)

            # 4) 预 009/010 旧基线 + 存量多态数据 + 连跑 009 两次 + 连跑 010 两次
            await cur.execute(f"USE `{db_mig}`")
            for stmt in _split_sql_file_statements(sql_001):
                await cur.execute(stmt)
            for stmt in _split_sql_file_statements(pre_009_002):
                await cur.execute(stmt)

            for nid, emp_id, idem_key, cat, content, wd_at in legacy_rows:
                await cur.execute(
                    "INSERT INTO wisp_work_notes "
                    "(note_id, employee_id, idempotency_key, category, content, tags_json, visibility, withdrawn_at, version) "
                    "VALUES (%s, %s, %s, %s, %s, '[]', 'private', %s, 1)",
                    (nid, emp_id, idem_key, cat, content, wd_at),
                )

            for _run in range(2):
                for stmt in _split_sql_file_statements(mig_009):
                    await cur.execute(stmt)
            for _run in range(2):
                for stmt in _split_sql_file_statements(mig_010):
                    await cur.execute(stmt)

            # 校验 content 列已移除
            await cur.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'wisp_work_notes'",
                (db_mig,),
            )
            col_names = {row[0] for row in await cur.fetchall()}
            assert "content" not in col_names
            assert {"relative_path", "active_path", "title", "description", "sha256", "size_bytes", "line_count"} <= col_names

            # 逐行校验精确回填结果
            await cur.execute(
                "SELECT note_id, relative_path, active_path, title, description, "
                "sha256, size_bytes, line_count, withdrawn_at "
                "FROM wisp_work_notes"
            )
            fetched = {row[0]: row for row in await cur.fetchall()}
            assert len(fetched) == 4
            for nid, _emp_id, _idem_key, _cat, raw_content, wd_at in legacy_rows:
                _, rel_path, active_path, title, desc, sha, size_b, line_cnt, db_wd = fetched[nid]
                exp_title, exp_desc, exp_sha, exp_size, exp_lines = _expected_009_backfill(raw_content)
                assert rel_path == f"legacy/{nid}.md"
                if wd_at is not None:
                    assert db_wd is not None
                    assert active_path is None
                else:
                    assert db_wd is None
                    assert active_path == f"legacy/{nid}.md"
                assert title == exp_title
                assert desc == exp_desc
                assert sha == exp_sha
                assert int(size_b) == exp_size
                assert int(line_cnt) == exp_lines

            # 四方 SHOW CREATE TABLE 16 表逐字一致
            snapshots: dict[str, dict[str, str]] = {}
            for label, db_name in (
                ("init_001_002", db_init),
                ("schema_sql_doc", db_doc),
                ("mysql_py_baseline", db_mpy),
                ("pre009_plus_009x2_010x2", db_mig),
            ):
                await cur.execute(f"SHOW TABLES FROM `{db_name}`")
                tables = sorted(row[0] for row in await cur.fetchall())
                assert len(tables) == 16, f"{label} 表数量异常：{len(tables)}"
                assert set(tables) == EXPECTED_ALL_TABLES
                ddl_map: dict[str, str] = {}
                for tbl in tables:
                    await cur.execute(f"SHOW CREATE TABLE `{db_name}`.`{tbl}`")
                    ddl_map[tbl] = (await cur.fetchone())[1]
                snapshots[label] = ddl_map

            baseline = snapshots["init_001_002"]
            for label in ("schema_sql_doc", "mysql_py_baseline", "pre009_plus_009x2_010x2"):
                assert set(snapshots[label].keys()) == set(baseline.keys())
                for tbl, expected_ddl in baseline.items():
                    assert snapshots[label][tbl] == expected_ddl, f"{label} 表 {tbl} DDL 不一致"
    finally:
        try:
            if created_dbs:
                async with conn.cursor() as cur:
                    for db_name in created_dbs:
                        await cur.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# 2. 沙盒路径校验、符号链接逃逸与字节/数量限额攻防
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sandbox_path_validation_and_traversal_blocked(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """拦截全部非法路径与目录穿越（含 NUL/协议/盘符/隐藏段/反斜杠/非小写 .md）。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    emp = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-sb",
        display_name="沙盒测试员",
        auth_subject="sub-t54-sb",
        wisp_tree_id="tree-t54-sb",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]

    bad_paths = (
        "../escape.md",
        "a/../b.md",
        "/abs.md",
        r"a\b.md",
        ".hidden.md",
        "dir/.hidden.md",
        "noext.txt",
        "a\x00b.md",
        "file:///tmp/x.md",
        r"C:\a.md",
        "UPPER.MD",
        "dir/",
        "dir/.secret/a.md",
    )
    for bad in bad_paths:
        with pytest.raises(InvalidInputError) as exc_norm:
            normalize_relative_path(bad)
        assert exc_norm.value.code == "invalid_note_path"

        with pytest.raises(InvalidInputError) as exc_create:
            await note_svc.create_note(
                emp.employee_id,
                relative_path=bad,
                description="非法路径测试",
                content="不应落盘",
            )
        assert exc_create.value.code == "invalid_note_path"

        with pytest.raises(InvalidInputError) as exc_read:
            await note_svc.read_note(emp.employee_id, relative_path=bad)
        assert exc_read.value.code == "invalid_note_path"

    for bad_prefix in ("../x", "/abs", r"a\b", ".hidden", "file:///tmp", r"C:\dir", "a\x00b"):
        with pytest.raises(InvalidInputError) as exc_pfx:
            normalize_dir_prefix(bad_prefix)
        assert exc_pfx.value.code == "invalid_dir_prefix"

    assert await note_svc.list_notes(emp.employee_id) == []
    assert not (tmp_path / "data" / "work_notes" / emp.employee_id).exists()


@pytest.mark.asyncio
async def test_symlink_escape_blocked_on_read_write_move_and_delete(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """员工目录下指向仓外 outside.md 的符号链接，读/写/移动/删盘均被阻断且外部文件字节不变。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    emp = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-sym",
        display_name="链接测试员",
        auth_subject="sub-t54-sym",
        wisp_tree_id="tree-t54-sym",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]

    outside_file = tmp_path / "outside.md"
    sentinel_bytes = b"OUTSIDE_SECRET_DO_NOT_TOUCH\n"
    outside_file.write_bytes(sentinel_bytes)
    outside_dir = tmp_path / "outside_dir"
    outside_dir.mkdir()

    emp_root = tmp_path / "data" / "work_notes" / emp.employee_id
    emp_root.mkdir(parents=True, exist_ok=True)
    file_link = emp_root / "escape.md"
    file_link.symlink_to(outside_file)
    dir_link = emp_root / "linkdir"
    dir_link.symlink_to(outside_dir)

    # 1) 创建到文件符号链接或目录符号链接之下均拒绝
    with pytest.raises(InvalidInputError) as exc_c1:
        await note_svc.create_note(
            emp.employee_id,
            relative_path="escape.md",
            description="尝试写穿 symlink",
            content="恶意覆盖",
        )
    assert exc_c1.value.code == "invalid_note_path"

    with pytest.raises(InvalidInputError) as exc_c2:
        await note_svc.create_note(
            emp.employee_id,
            relative_path="linkdir/sub.md",
            description="尝试写穿目录 symlink",
            content="恶意逃逸",
        )
    assert exc_c2.value.code == "invalid_note_path"
    assert list(outside_dir.iterdir()) == []
    assert outside_file.read_bytes() == sentinel_bytes

    # 2) 既有正常笔记被替换为 symlink 后：read/edit/move 拒抛 invalid_note_path，delete 跳过删盘且外部不变
    created = (
        await note_svc.create_note(
            emp.employee_id,
            relative_path="target.md",
            description="正常笔记",
            content="原始安全正文",
        )
    ).note
    real_path = emp_root / "target.md"
    real_path.unlink()
    real_path.symlink_to(outside_file)

    with pytest.raises(InvalidInputError) as exc_r:
        await note_svc.read_note(emp.employee_id, note_id=created.note_id)
    assert exc_r.value.code == "invalid_note_path"

    with pytest.raises(InvalidInputError) as exc_e:
        await note_svc.edit_note(
            emp.employee_id,
            note_id=created.note_id,
            expected_version=created.version,
            mode="insert_after",
            start_line=1,
            new_text="注入行",
        )
    assert exc_e.value.code == "invalid_note_path"

    with pytest.raises(InvalidInputError) as exc_m:
        await note_svc.move_note(
            emp.employee_id,
            note_id=created.note_id,
            expected_version=created.version,
            new_relative_path="moved.md",
        )
    assert exc_m.value.code == "invalid_note_path"

    # move 目标为符号链接同样被拦截
    clean_note = (
        await note_svc.create_note(
            emp.employee_id,
            relative_path="clean.md",
            description="待移动正常笔记",
            content="安全正文",
        )
    ).note
    with pytest.raises(InvalidInputError) as exc_mdst:
        await note_svc.move_note(
            emp.employee_id,
            note_id=clean_note.note_id,
            expected_version=clean_note.version,
            new_relative_path="escape.md",
        )
    assert exc_mdst.value.code == "invalid_note_path"

    # delete_note 逻辑撤回留墓碑但拒绝删除 symlink 与外部目标文件
    del_res = await note_svc.delete_note(
        emp.employee_id,
        note_id=created.note_id,
        expected_version=created.version,
    )
    assert del_res.no_change is False
    assert real_path.is_symlink()
    assert outside_file.read_bytes() == sentinel_bytes


@pytest.mark.asyncio
async def test_work_note_bytes_and_file_count_limits(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """超 work_note_max_bytes 与 work_note_max_files_per_employee 拒绝；删除释放配额后可再建。"""
    policy = WispPolicySettings(
        max_hops=3,
        work_note_max_bytes=1024,
        work_note_max_files_per_employee=2,
    )
    svc_bag = _make_services(isolated_mysql, tmp_path, policy=policy)
    emp = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-lim",
        display_name="限额测试员",
        auth_subject="sub-t54-lim",
        wisp_tree_id="tree-t54-lim",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]

    with pytest.raises(InvalidInputError) as exc_big:
        await note_svc.create_note(
            emp.employee_id,
            relative_path="too_big.md",
            description="超体积测试",
            content="A" * 1025,
        )
    assert exc_big.value.code == "note_too_large"
    assert not (tmp_path / "data" / "work_notes" / emp.employee_id / "too_big.md").exists()

    n1 = (
        await note_svc.create_note(
            emp.employee_id,
            relative_path="f1.md",
            description="文件一",
            content="小正文一",
        )
    ).note
    await note_svc.create_note(
        emp.employee_id,
        relative_path="f2.md",
        description="文件二",
        content="小正文二",
    )

    with pytest.raises(InvalidInputError) as exc_edit_big:
        await note_svc.edit_note(
            emp.employee_id,
            note_id=n1.note_id,
            expected_version=n1.version,
            mode="insert_after",
            start_line=1,
            new_text="B" * 1025,
        )
    assert exc_edit_big.value.code == "note_too_large"

    with pytest.raises(BusinessPolicyError) as exc_cnt:
        await note_svc.create_note(
            emp.employee_id,
            relative_path="f3.md",
            description="超文件数测试",
            content="小正文三",
        )
    assert exc_cnt.value.code == "work_note_limit_exceeded"
    assert not (tmp_path / "data" / "work_notes" / emp.employee_id / "f3.md").exists()

    # 删除释放配额后可重新新建
    await note_svc.delete_note(emp.employee_id, note_id=n1.note_id, expected_version=n1.version)
    n3 = (
        await note_svc.create_note(
            emp.employee_id,
            relative_path="f3.md",
            description="释放配额后新建",
            content="终于可以创建",
        )
    ).note
    assert n3.relative_path == "f3.md"


# ---------------------------------------------------------------------------
# 3. CRUD + 全 6 模式编辑 + 乐观锁 + move/delete/search
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_crud_nested_dirs_filters_pagination_fence_and_colleague_access(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证多级目录建档、重名 correctable、幂等去重、轻索引过滤、行号分页围栏与同事权限隔离。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-alice",
        display_name="陈清禾",
        aliases=("Qinghe",),
        auth_subject="sub-t54-alice",
        wisp_tree_id="tree-t54-alice",
    )
    bob = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-bob",
        display_name="林知夏",
        auth_subject="sub-t54-bob",
        wisp_tree_id="tree-t54-bob",
    )
    alice_tools = _tool_map(
        build_group1_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=svc_bag["note_svc"],
            artifact_service=svc_bag["art_svc"],
        )
    )
    bob_tools = _tool_map(
        build_group1_tools(
            owner_employee_id=bob.employee_id,
            work_note_service=svc_bag["note_svc"],
            artifact_service=svc_bag["art_svc"],
        )
    )

    body_lines = "\n".join(
        [
            "# 第四季度推进计划",
            "第一阶段：完成核心联调",
            "围栏逃逸测试 ```python",
            "第四行：预算复核",
            "第五行：上线验收",
        ]
    )
    res1 = await _call_tool(
        alice_tools["create_work_note"],
        relative_path="projects/q4/plan.md",
        description="第四季度项目推进与联调计划",
        content=body_lines,
        category="process",
        tags=["Q4", "联调"],
        visibility="shareable",
        idempotency_key="idem-q4-plan-1",
    )
    assert res1.result.status == "succeeded"
    nid_pub = res1.result.tool_result["note_id"]
    assert res1.result.tool_result["deduplicated"] is False
    assert (tmp_path / "data" / "work_notes" / alice.employee_id / "projects" / "q4" / "plan.md").is_file()

    # 同 idempotency_key 幂等去重
    res_dup_key = await _call_tool(
        alice_tools["create_work_note"],
        relative_path="projects/q4/plan.md",
        description="第四季度项目推进与联调计划",
        content=body_lines,
        idempotency_key="idem-q4-plan-1",
    )
    assert res_dup_key.result.status == "succeeded"
    assert res_dup_key.result.tool_result["deduplicated"] is True
    assert res_dup_key.result.tool_result["note_id"] == nid_pub

    # 重名路径（不同幂等键）-> correctable 并引导 read_work_note + edit_work_note
    res_dup_path = await _call_tool(
        alice_tools["create_work_note"],
        relative_path="projects/q4/plan.md",
        description="重复路径测试",
        content="尝试覆盖",
        idempotency_key="idem-q4-plan-2",
    )
    assert res_dup_path.result.status == "failed"
    assert res_dup_path.result.failure_mode == "correctable"
    assert res_dup_path.result.tool_result["code"] == "note_path_exists"
    assert "read_work_note" in res_dup_path.result.tool_result["next_step"]
    assert "edit_work_note" in res_dup_path.result.tool_result["next_step"]

    res_priv = await _call_tool(
        alice_tools["create_work_note"],
        relative_path="private/journal.md",
        description="个人私密随笔",
        content="私密思考：不对外公开",
        category="todo",
        tags=["私密"],
    )
    assert res_priv.result.status == "succeeded"
    assert res_priv.result.tool_result["visibility"] == "private"
    nid_priv = res_priv.result.tool_result["note_id"]

    # list_work_notes 轻索引（不含正文）及全维度过滤
    ls_all = await _call_tool(alice_tools["list_work_notes"])
    assert ls_all.result.status == "succeeded"
    assert len(ls_all.result.tool_result["items"]) == 2
    for item in ls_all.result.tool_result["items"]:
        assert "content" not in item

    ls_filtered = await _call_tool(
        alice_tools["list_work_notes"],
        dir_prefix="projects/q4",
        visibility="shareable",
        category="process",
        tags=["Q4", "联调"],
    )
    assert [it["note_id"] for it in ls_filtered.result.tool_result["items"]] == [nid_pub]

    ls_tag_miss = await _call_tool(alice_tools["list_work_notes"], tags=["Q4", "不存在标签"])
    assert ls_tag_miss.result.tool_result["items"] == []

    # read_work_note 1-indexed 行号分页 + has_more + fence_untrusted_text 安全围栏
    page1 = await _call_tool(
        alice_tools["read_work_note"],
        relative_path="projects/q4/plan.md",
        start_line=1,
        end_line=3,
    )
    assert page1.result.status == "succeeded"
    assert page1.result.tool_result["start_line"] == 1
    assert page1.result.tool_result["end_line"] == 3
    assert page1.result.tool_result["total_lines"] == 5
    assert page1.result.tool_result["has_more"] is True
    assert page1.result.tool_result["content"].startswith("1: # 第四季度推进计划\n2: 第一阶段：完成核心联调\n3: ")
    fb_text = page1.result.content.text
    assert "```text\n" in fb_text
    assert "'''python" in fb_text

    page2 = await _call_tool(
        alice_tools["read_work_note"],
        note_id=nid_pub,
        start_line=4,
    )
    assert page2.result.tool_result["has_more"] is False
    assert page2.result.tool_result["end_line"] == 5
    assert "4: 第四行：预算复核" in page2.result.tool_result["content"]

    # 同事私密拒读、公开可按 note_id 读
    bob_priv = await _call_tool(bob_tools["read_work_note"], note_id=nid_priv)
    assert bob_priv.result.status == "failed"
    assert bob_priv.result.tool_result["code"] == "note_not_found"

    bob_pub = await _call_tool(bob_tools["read_work_note"], note_id=nid_pub, start_line=1, end_line=2)
    assert bob_pub.result.status == "succeeded"
    assert bob_pub.result.tool_result["owner_display_name"] == "陈清禾"


@pytest.mark.asyncio
async def test_edit_work_note_all_six_modes_bounds_and_optimistic_lock(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """全覆盖 edit_work_note 6 模式、replace_snippet 唯一命中约束、空文件 insert_after(0)、越界与乐观锁。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    emp = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-edit",
        display_name="编辑测试员",
        auth_subject="sub-t54-edit",
        wisp_tree_id="tree-t54-edit",
    )
    tools = _tool_map(
        build_group1_tools(
            owner_employee_id=emp.employee_id,
            work_note_service=svc_bag["note_svc"],
            artifact_service=svc_bag["art_svc"],
        )
    )
    note_repo: WorkNoteRepository = svc_bag["note_repo"]
    disk_path = tmp_path / "data" / "work_notes" / emp.employee_id / "docs" / "handbook.md"

    created = await _call_tool(
        tools["create_work_note"],
        relative_path="docs/handbook.md",
        description="初始手册摘要",
        content="L1\nDUP\nL3\nDUP",
        title="初始手册标题",
    )
    nid = created.result.tool_result["note_id"]
    ver = created.result.tool_result["version"]
    assert ver == 1

    # 1) replace_lines
    r = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="replace_lines",
        start_line=1,
        end_line=1,
        new_text="L1-NEW",
    )
    assert r.result.status == "succeeded"
    ver = r.result.tool_result["version"]
    assert disk_path.read_text(encoding="utf-8") == "L1-NEW\nDUP\nL3\nDUP"

    # 2) insert_before
    r = await _call_tool(
        tools["edit_work_note"],
        relative_path="docs/handbook.md",
        expected_version=ver,
        mode="insert_before",
        start_line=1,
        new_text="HEADER",
    )
    assert r.result.status == "succeeded"
    ver = r.result.tool_result["version"]
    assert disk_path.read_text(encoding="utf-8") == "HEADER\nL1-NEW\nDUP\nL3\nDUP"

    # 3) insert_after
    r = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="insert_after",
        start_line=5,
        new_text="FOOTER",
    )
    assert r.result.status == "succeeded"
    ver = r.result.tool_result["version"]
    assert disk_path.read_text(encoding="utf-8") == "HEADER\nL1-NEW\nDUP\nL3\nDUP\nFOOTER"

    # 4) delete_lines
    r = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="delete_lines",
        start_line=1,
        end_line=1,
    )
    assert r.result.status == "succeeded"
    ver = r.result.tool_result["version"]
    assert disk_path.read_text(encoding="utf-8") == "L1-NEW\nDUP\nL3\nDUP\nFOOTER"

    # 5) replace_snippet：0 命中与 >=2 命中均 correctable 且盘库不变
    snap_bytes = disk_path.read_bytes()
    miss = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="replace_snippet",
        old_text="NO_SUCH_TEXT",
        new_text="X",
    )
    assert miss.result.status == "failed"
    assert miss.result.failure_mode == "correctable"
    assert miss.result.tool_result["code"] == "snippet_match_error"
    assert disk_path.read_bytes() == snap_bytes

    multi = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="replace_snippet",
        old_text="DUP",
        new_text="ONCE",
    )
    assert multi.result.status == "failed"
    assert multi.result.failure_mode == "correctable"
    assert multi.result.tool_result["code"] == "snippet_match_error"
    assert disk_path.read_bytes() == snap_bytes
    assert (await note_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=nid)).version == ver

    hit1 = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="replace_snippet",
        old_text="L3\nDUP",
        new_text="L3-OK\nL4-OK",
    )
    assert hit1.result.status == "succeeded"
    ver = hit1.result.tool_result["version"]
    assert disk_path.read_text(encoding="utf-8") == "L1-NEW\nDUP\nL3-OK\nL4-OK\nFOOTER"

    # 6) update_meta：仅改元信息，不动正文与 sha256
    before_meta = await note_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=nid)
    before_bytes = disk_path.read_bytes()
    meta_res = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="update_meta",
        title="新版手册标题",
        description="新版手册摘要说明",
        tags=["手册", "定稿"],
    )
    assert meta_res.result.status == "succeeded"
    ver = meta_res.result.tool_result["version"]
    after_meta = await note_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=nid)
    assert after_meta is not None
    assert after_meta.title == "新版手册标题"
    assert after_meta.description == "新版手册摘要说明"
    assert after_meta.tags == ("手册", "定稿")
    assert after_meta.sha256 == before_meta.sha256
    assert after_meta.line_count == before_meta.line_count
    assert disk_path.read_bytes() == before_bytes

    # 行号越界与乐观锁冲突均拒改
    oob = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="replace_lines",
        start_line=1,
        end_line=99,
        new_text="BOOM",
    )
    assert oob.result.status == "failed"
    assert oob.result.tool_result["code"] == "line_out_of_range"

    stale = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver - 1,
        mode="replace_snippet",
        old_text="FOOTER",
        new_text="STALE",
    )
    assert stale.result.status == "failed"
    assert stale.result.failure_mode == "failed"
    assert stale.result.tool_result["code"] == "note_version_conflict"
    assert disk_path.read_bytes() == before_bytes

    # 清空至 0 行后 insert_after(start_line=0) 合法重生
    cleared = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="delete_lines",
        start_line=1,
        end_line=5,
    )
    assert cleared.result.status == "succeeded"
    assert cleared.result.tool_result["line_count"] == 0
    ver = cleared.result.tool_result["version"]

    reborn = await _call_tool(
        tools["edit_work_note"],
        note_id=nid,
        expected_version=ver,
        mode="insert_after",
        start_line=0,
        new_text="空文件重生第一行\n第二行",
    )
    assert reborn.result.status == "succeeded"
    assert reborn.result.tool_result["line_count"] == 2
    assert disk_path.read_text(encoding="utf-8") == "空文件重生第一行\n第二行"


@pytest.mark.asyncio
async def test_manage_work_note_move_visibility_delete_and_search(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """验证 move 保 note_id 零断链、清旧空目录、delete 幂等删盘与重建同路径、search_work_notes 精准隔离。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-mg-a",
        display_name="陈清禾",
        aliases=("Qinghe",),
        auth_subject="sub-t54-mg-a",
        wisp_tree_id="tree-t54-mg-a",
    )
    bob = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-mg-b",
        display_name="林知夏",
        auth_subject="sub-t54-mg-b",
        wisp_tree_id="tree-t54-mg-b",
    )
    alice_tools = _tool_map(
        build_group1_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=svc_bag["note_svc"],
            artifact_service=svc_bag["art_svc"],
        )
    )
    bob_tools = _tool_map(
        build_group1_tools(
            owner_employee_id=bob.employee_id,
            work_note_service=svc_bag["note_svc"],
            artifact_service=svc_bag["art_svc"],
        )
    )
    emp_root = tmp_path / "data" / "work_notes" / alice.employee_id

    c_res = await _call_tool(
        alice_tools["create_work_note"],
        relative_path="deep/nested/old.md",
        description="搬迁前项目说明",
        content="第一行引言\n关键锚点词 ALPHA_NEEDLE " + ("背景" * 90) + "\n第三行收尾",
        category="knowhow",
    )
    nid = c_res.result.tool_result["note_id"]
    ver = c_res.result.tool_result["version"]

    # 模拟存在外部引用与协同引用指针绑定 note_id
    await svc_bag["ref_repo"].upsert(
        employee_id=bob.employee_id,
        ref_type="work_note",
        ref_id=nid,
        source="viewed",
    )

    # move 原子迁移 + 清理旧空子目录 + note_id 永不变
    moved = await _call_tool(
        alice_tools["manage_work_note"],
        note_id=nid,
        action="move",
        expected_version=ver,
        new_relative_path="archive/2026/new.md",
    )
    assert moved.result.status == "succeeded"
    assert moved.result.tool_result["note_id"] == nid
    assert moved.result.tool_result["relative_path"] == "archive/2026/new.md"
    ver = moved.result.tool_result["version"]
    assert not (emp_root / "deep").exists()
    assert (emp_root / "archive" / "2026" / "new.md").is_file()

    # 引用记录依然指向同一个有效 note_id（零断链）
    ext_rows = await svc_bag["ref_repo"].list_for_owner(employee_id=bob.employee_id)
    assert [r.ref_id for r in ext_rows] == [nid]

    # search mine 可命中正文行号 2 且 snippet 精简截断；company_public 此时绝不泄露 private
    s_mine = await _call_tool(alice_tools["search_work_notes"], query="ALPHA_NEEDLE", scope="mine")
    assert s_mine.result.status == "succeeded"
    assert len(s_mine.result.tool_result["items"]) == 1
    hit = s_mine.result.tool_result["items"][0]
    assert hit["note_id"] == nid
    assert hit["matches"][0]["line"] == 2
    assert "ALPHA_NEEDLE" in hit["matches"][0]["snippet"]
    assert len(hit["matches"][0]["snippet"]) <= 210

    s_pub_before = await _call_tool(bob_tools["search_work_notes"], query="ALPHA_NEEDLE", scope="company_public")
    assert s_pub_before.result.tool_result["items"] == []

    # set_visibility -> shareable 后，Bob 的 company_public 搜索命中该文件第 2 行
    vis_res = await _call_tool(
        alice_tools["manage_work_note"],
        note_id=nid,
        action="set_visibility",
        expected_version=ver,
        visibility="shareable",
    )
    assert vis_res.result.status == "succeeded"
    ver = vis_res.result.tool_result["version"]
    assert vis_res.result.tool_result["visibility"] == "shareable"

    s_pub_after = await _call_tool(
        bob_tools["search_work_notes"],
        query="ALPHA_NEEDLE",
        scope="company_public",
        owner_name="Qinghe",
    )
    assert len(s_pub_after.result.tool_result["items"]) == 1
    assert s_pub_after.result.tool_result["items"][0]["matches"][0]["line"] == 2

    # delete 留墓碑 + 物理删盘 + 清理空子目录（保留 emp_root）
    del1 = await _call_tool(
        alice_tools["manage_work_note"],
        note_id=nid,
        action="delete",
        expected_version=ver,
    )
    assert del1.result.status == "succeeded"
    assert del1.result.tool_result["no_change"] is False
    assert not (emp_root / "archive").exists()
    assert emp_root.is_dir()

    # 重复 delete 幂等返回 no_change=True
    del2 = await _call_tool(
        alice_tools["manage_work_note"],
        note_id=nid,
        action="delete",
        expected_version=ver + 1,
    )
    assert del2.result.status == "succeeded"
    assert del2.result.tool_result["no_change"] is True

    # 同路径释放后可重新创建新笔记
    recreate = await _call_tool(
        alice_tools["create_work_note"],
        relative_path="archive/2026/new.md",
        description="同路径重建新文档",
        content="全新内容",
    )
    assert recreate.result.status == "succeeded"
    assert recreate.result.tool_result["note_id"] != nid


# ---------------------------------------------------------------------------
# 4. 单文件可见性与全入口防泄守卫
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_visibility_default_private_and_sealed_artifact_guard(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """private 与 shareable+sensitive 原件的 ID 与片段在 create/edit/update_meta/set_visibility 全链路阻断。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    emp = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-sec",
        display_name="保密测试员",
        auth_subject="sub-t54-sec",
        wisp_tree_id="tree-t54-sec",
    )
    art_svc: ArtifactService = svc_bag["art_svc"]
    priv_snippet = "绝密薪酬结构表核准金额九十八万元"
    sens_snippet = "敏感合同违约赔付基准条款二百万元"
    priv_art = (
        await art_svc.upload_artifact(
            emp.employee_id,
            filename="salary.txt",
            content_bytes=f"内部机密\n{priv_snippet}\n仅供本人核对".encode("utf-8"),
            mime_type="text/plain",
            visibility="private",
        )
    ).artifact
    sens_art = (
        await art_svc.upload_artifact(
            emp.employee_id,
            filename="contract.txt",
            content_bytes=f"法务底稿\n{sens_snippet}\n不可外泄".encode("utf-8"),
            mime_type="text/plain",
            visibility="shareable",
            sensitivity_level="sensitive",
        )
    ).artifact

    tools = _tool_map(
        build_group1_tools(
            owner_employee_id=emp.employee_id,
            work_note_service=svc_bag["note_svc"],
            artifact_service=art_svc,
        )
    )
    note_repo: WorkNoteRepository = svc_bag["note_repo"]

    # 默认 visibility=private，即使含私密原件信息也仅个人可见
    default_priv = await _call_tool(
        tools["create_work_note"],
        relative_path="priv/ok.md",
        description="默认私密笔记",
        content=f"参考 {priv_art.artifact_id}",
    )
    assert default_priv.result.status == "succeeded"
    assert default_priv.result.tool_result["visibility"] == "private"

    # create_work_note(visibility='shareable') 分别在 title/description/content 夹带 ID 或片段 -> 全部拦截
    create_cases = [
        ("c1.md", f"含私密ID {priv_art.artifact_id}", "正常摘要", "正常正文"),
        ("c2.md", "正常标题", f"含私密片段 {priv_snippet}", "正常正文"),
        ("c3.md", "正常标题", "正常摘要", f"正文夹带 {sens_art.artifact_id}"),
        ("c4.md", f"含敏感片段 {sens_snippet}", "正常摘要", "正常正文"),
    ]
    for path, title, desc, content in create_cases:
        res = await _call_tool(
            tools["create_work_note"],
            relative_path=f"blocked/{path}",
            title=title,
            description=desc,
            content=content,
            visibility="shareable",
        )
        assert res.result.status == "failed"
        assert res.result.tool_result["code"] == "sealed_artifact_forbidden"
        assert not (tmp_path / "data" / "work_notes" / emp.employee_id / "blocked" / path).exists()
        assert await note_repo.get_by_path_for_owner(
            owner_employee_id=emp.employee_id,
            relative_path=f"blocked/{path}",
        ) is None

    # 已有 shareable 笔记通过 edit_work_note（含 update_meta 仅改 title 或 description）夹带 -> 全部阻断且盘库零污染
    clean_pub = await _call_tool(
        tools["create_work_note"],
        relative_path="pub/clean.md",
        title="干净公开标题",
        description="干净公开摘要",
        content="第一行干净内容",
        visibility="shareable",
    )
    pub_id = clean_pub.result.tool_result["note_id"]
    pub_ver = clean_pub.result.tool_result["version"]
    pub_file = tmp_path / "data" / "work_notes" / emp.employee_id / "pub" / "clean.md"
    pub_bytes_before = pub_file.read_bytes()

    for edit_kwargs in (
        {"mode": "update_meta", "title": f"泄漏 {priv_art.artifact_id}"},
        {"mode": "update_meta", "description": f"泄漏 {sens_snippet}"},
        {"mode": "insert_after", "start_line": 1, "new_text": priv_snippet},
        {"mode": "replace_snippet", "old_text": "干净内容", "new_text": sens_art.artifact_id},
    ):
        res = await _call_tool(
            tools["edit_work_note"],
            note_id=pub_id,
            expected_version=pub_ver,
            **edit_kwargs,
        )
        assert res.result.status == "failed"
        assert res.result.tool_result["code"] == "sealed_artifact_forbidden"
        db_now = await note_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=pub_id)
        assert db_now is not None
        assert db_now.version == pub_ver
        assert db_now.title == "干净公开标题"
        assert db_now.description == "干净公开摘要"
        assert pub_file.read_bytes() == pub_bytes_before

    # private 笔记在 title/description/content 夹带 -> manage_work_note(set_visibility=shareable) 全部阻断
    priv_cases = [
        ("pv1.md", f"私密标题含 {priv_snippet}", "正常摘要", "正常正文"),
        ("pv2.md", "正常标题", f"私密摘要含 {sens_art.artifact_id}", "正常正文"),
        ("pv3.md", "正常标题", "正常摘要", f"私密正文含 {priv_art.artifact_id}"),
    ]
    for path, title, desc, content in priv_cases:
        cr = await _call_tool(
            tools["create_work_note"],
            relative_path=f"priv/{path}",
            title=title,
            description=desc,
            content=content,
            visibility="private",
        )
        nid = cr.result.tool_result["note_id"]
        ver = cr.result.tool_result["version"]
        sw = await _call_tool(
            tools["manage_work_note"],
            note_id=nid,
            action="set_visibility",
            expected_version=ver,
            visibility="shareable",
        )
        assert sw.result.status == "failed"
        assert sw.result.tool_result["code"] == "sealed_artifact_forbidden"
        db_now = await note_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=nid)
        assert db_now is not None
        assert db_now.visibility == "private"
        assert db_now.version == ver


# ---------------------------------------------------------------------------
# 5. 全消费者联动（受限评估器、冻结分身、relay_miner、HTTP、Tool Schema）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consumers_restricted_eval_frozen_avatar_relay_miner_and_schemas(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """验证 Schema、受限评估器 reply_direct、冻结分身 cutoff_at、relay_miner 摘要摘录与边理由防抄。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-c-a",
        display_name="陈清禾",
        auth_subject="sub-t54-c-a",
        wisp_tree_id="tree-t54-c-a",
    )
    bob = await svc_bag["emp_repo"].create(
        employee_id="emp-t54-c-b",
        display_name="林知夏",
        auth_subject="sub-t54-c-b",
        wisp_tree_id="tree-t54-c-b",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]
    relay_repo: RelayRepository = svc_bag["relay_repo"]

    # 1) validate_tool_schemas 校验 6 新笔记工具 + read_shareable_work_note + inspect_owner_work_note
    fg_tools = build_foreground_wisp_tools(
        owner_employee_id=alice.employee_id,
        work_note_service=note_svc,
        artifact_service=svc_bag["art_svc"],
        relay_service=svc_bag["relay_svc"],
        max_hops=3,
    )
    restricted_tools = build_restricted_relay_eval_tools(
        owner_employee_id=bob.employee_id,
        relay_id=str(uuid.uuid4()),
        work_note_service=note_svc,
        artifact_service=svc_bag["art_svc"],
        relay_service=svc_bag["relay_svc"],
    )
    frozen_tools = build_frozen_avatar_custom_tools(
        owner_employee_id=alice.employee_id,
        work_note_service=note_svc,
        relay_repo=relay_repo,
        employee_repo=svc_bag["emp_repo"],
        artifact_service=svc_bag["art_svc"],
        guidance_service=svc_bag["guide_svc"],
        guidance_max_active=5,
    )
    validate_tool_schemas(fg_tools)
    validate_tool_schemas(restricted_tools)
    validate_tool_schemas(frozen_tools)
    fg_names = {t.name for t in fg_tools}
    assert {
        "list_work_notes",
        "read_work_note",
        "create_work_note",
        "edit_work_note",
        "manage_work_note",
        "search_work_notes",
    } <= fg_names
    assert not ({"append_work_note", "mark_correction_or_withdraw"} & fg_names)
    assert "read_shareable_work_note" in {t.name for t in restricted_tools}
    assert "inspect_owner_work_note" in {t.name for t in frozen_tools}

    # 准备受限评估与冻结分身测试笔记
    bob_pub = (
        await note_svc.create_note(
            bob.employee_id,
            relative_path="public/sla.md",
            title="对外交付窗口",
            description="工作日十点至十八点响应",
            content="第一行：标准响应 SLA 为 2 小时\n第二行：工作日 10:00-18:00 受理",
            visibility="shareable",
        )
    ).note
    bob_priv = (
        await note_svc.create_note(
            bob.employee_id,
            relative_path="private/cost.md",
            title="内部成本核算",
            description="绝密单价",
            content="绝密内部采购底价不可对外透露",
            visibility="private",
        )
    ).note

    relay = await relay_repo.create_outbound(
        owner_employee_id=alice.employee_id,
        to_employee_id=bob.employee_id,
        intent="ask",
        summary="请问标准交付响应窗口是什么？",
    )

    async def _ok_receipt(_relay: Any, _actor: str) -> bool:
        return True

    async def _ok_notice(_relay: Any) -> bool:
        return True

    svc_bag["relay_svc"].bind_callbacks(
        on_relay_reply_receipt=_ok_receipt,
        on_owner_direct_reply_notice=_ok_notice,
    )

    chat = FakeChatProvider()
    manager = WispAgentManager(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        mysql=isolated_mysql,
        employee_repo=svc_bag["emp_repo"],
        work_note_service=note_svc,
        artifact_service=svc_bag["art_svc"],
        relay_service=svc_bag["relay_svc"],
        guidance_service=svc_bag["guide_svc"],
        relay_repo=relay_repo,
        chat_provider=chat,
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    manager.start()
    try:
        # 2) 方案 A 受限评估器：recall 轻索引 + 拒读 private + 读 shareable + reply_direct
        chat.enqueue(
            make_tool_call_completion("recall_my_context", {"visibility": "private", "include_relays": True}),
            make_tool_call_completion("read_shareable_work_note", {"note_id": bob_priv.note_id}),
            make_tool_call_completion(
                "read_shareable_work_note",
                {"note_id": bob_pub.note_id, "start_line": 1, "end_line": 2},
            ),
            make_tool_call_completion(
                "resolve_relay",
                {
                    "relay_id": relay.relay_id,
                    "action": "reply_direct",
                    "reply_summary": "工作日 10:00-18:00 受理，标准响应 SLA 为 2 小时。",
                    "cited_note_ids": [bob_pub.note_id],
                },
            ),
            make_finish_completion("已按公开工作笔记直接答复对方。"),
        )
        eval_res = await manager.evaluate_inbound_relay_restricted(bob, relay)
        assert "已按公开工作笔记直接答复对方" in eval_res.answer
        updated_relay = await relay_repo.get_for_owner(owner_employee_id=bob.employee_id, relay_id=relay.relay_id)
        assert updated_relay is not None
        assert updated_relay.status == "answered_direct"
        assert updated_relay.cited_note_ids == (bob_pub.note_id,)

        # 检查实际发回模型的全部工具结果（按首次出现保序，兼容 agent-core 对纠错失败轮次的上下文折叠）
        eval_tool_msgs: list[str] = []
        for call in chat.calls:
            for msg in call["messages"]:
                if msg.get("role") == "tool":
                    txt = str(msg.get("content", ""))
                    if txt not in eval_tool_msgs:
                        eval_tool_msgs.append(txt)
        recall_msg = next(m for m in eval_tool_msgs if "个人共享台账回忆结果" in m)
        priv_read_msg = next(m for m in eval_tool_msgs if "查阅共享工作笔记未完成" in m)
        pub_read_msg = next(m for m in eval_tool_msgs if "共享工作笔记正文" in m)
        resolve_msg = next(m for m in eval_tool_msgs if "answered_direct" in m)
        assert bob_pub.note_id in recall_msg
        assert bob_priv.note_id not in recall_msg
        assert "标准响应 SLA 为 2 小时" not in recall_msg
        assert "近期协同" not in recall_msg
        assert "笔记不存在" in priv_read_msg
        assert "绝密内部采购底价不可对外透露" not in priv_read_msg
        assert "1: 第一行：标准响应 SLA 为 2 小时" in pub_read_msg
        assert "```text\n" in pub_read_msg
        assert "answered_direct" in resolve_msg

        # 3) 冻结分身：read_owner_work_notes 轻目录 + inspect_owner_work_note 严守 cutoff_at
        t_early = datetime(2026, 12, 20, 8, 0, 0, tzinfo=timezone.utc)
        cutoff = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
        t_late = datetime(2026, 12, 20, 15, 0, 0, tzinfo=timezone.utc)

        early_priv = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="fz/early_priv.md",
                title="冻结前私密记录",
                description="冻结前摘要",
                content="冻结前第一行\n冻结前第二行正文",
                visibility="private",
            )
        ).note
        late_note = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="fz/late.md",
                title="冻结后新增记录",
                description="冻结后摘要",
                content="冻结后机密内容绝不可见",
                visibility="shareable",
            )
        ).note
        async with isolated_mysql.transaction() as cur:
            await cur.execute(
                "UPDATE wisp_work_notes SET created_at = %s, updated_at = %s WHERE note_id = %s",
                (t_early.replace(tzinfo=None), t_early.replace(tzinfo=None), early_priv.note_id),
            )
            await cur.execute(
                "UPDATE wisp_work_notes SET created_at = %s, updated_at = %s WHERE note_id = %s",
                (t_late.replace(tzinfo=None), t_late.replace(tzinfo=None), late_note.note_id),
            )

        prev_calls = len(chat.calls)
        chat.enqueue(
            make_tool_call_completion("read_owner_work_notes", {}),
            make_tool_call_completion("inspect_owner_work_note", {"note_id": late_note.note_id}),
            make_tool_call_completion(
                "inspect_owner_work_note",
                {"note_id": early_priv.note_id, "start_line": 1, "end_line": 2},
            ),
            make_finish_completion("冻结分身已完成核查。"),
        )
        async with manager.open_frozen_avatar(alice, cutoff_at=cutoff) as avatar:
            av_res = await avatar.ask("请查冻结边界内的工作笔记。")
            assert "冻结分身已完成核查" in av_res.answer

        av_tool_msgs: list[str] = []
        for call in chat.calls[prev_calls:]:
            for msg in call["messages"]:
                if msg.get("role") == "tool":
                    txt = str(msg.get("content", ""))
                    if txt not in av_tool_msgs:
                        av_tool_msgs.append(txt)
        av_list_msg = next(m for m in av_tool_msgs if "个人工作笔记轻目录" in m)
        av_late_msg = next(m for m in av_tool_msgs if "查阅个人工作笔记未完成" in m)
        av_early_msg = next(m for m in av_tool_msgs if "个人工作笔记正文" in m)
        assert early_priv.note_id in av_list_msg
        assert "冻结前第二行正文" not in av_list_msg
        assert late_note.note_id not in av_list_msg
        assert "冻结时间边界" in av_late_msg
        assert "冻结后机密内容绝不可见" not in av_late_msg
        assert "2: 冻结前第二行正文" in av_early_msg
        assert "```text\n" in av_early_msg
    finally:
        await manager.close()

    # 4) relay_miner：peek_employee_work_notes 有界摘录 + DAG 边理由抄写正文/标题/摘要全拦截
    secret_title = "跨部门秘密调拨审批代号九九八"
    secret_desc = "内部秘密摘要严禁抄写至事件边"
    secret_tail = "正文尾部未截断秘密片段必须被拦"
    long_content = ("前缀填充" * 120) + "\n" + secret_tail
    miner_note = (
        await note_svc.create_note(
            alice.employee_id,
            relative_path="miner/secret_trace.md",
            title=secret_title,
            description=secret_desc,
            content=long_content,
            tags=["线索"],
        )
    ).note
    now_utc = datetime.now(timezone.utc)
    miner_r1 = await relay_repo.create_outbound(
        owner_employee_id=alice.employee_id,
        to_employee_id=bob.employee_id,
        intent="ask",
        summary="确认排期起点",
    )
    miner_r2 = await relay_repo.create_outbound(
        owner_employee_id=bob.employee_id,
        to_employee_id=alice.employee_id,
        intent="notify",
        summary="补充反馈节点",
        no_reply_needed=True,
    )
    # 保证 r1 < r2 < cutoff
    t1 = now_utc - timedelta(minutes=10)
    t2 = now_utc - timedelta(minutes=5)
    t_note = now_utc - timedelta(minutes=8)
    async with isolated_mysql.transaction() as cur:
        await cur.execute(
            "UPDATE wisp_relays SET created_at = %s, updated_at = %s WHERE relay_id = %s",
            (t1.replace(tzinfo=None), t1.replace(tzinfo=None), miner_r1.relay_id),
        )
        await cur.execute(
            "UPDATE wisp_relays SET created_at = %s, updated_at = %s WHERE relay_id = %s",
            (t2.replace(tzinfo=None), t2.replace(tzinfo=None), miner_r2.relay_id),
        )
        await cur.execute(
            "UPDATE wisp_work_notes SET created_at = %s, updated_at = %s WHERE note_id = %s",
            (t_note.replace(tzinfo=None), t_note.replace(tzinfo=None), miner_note.note_id),
        )

    decision = TraceDecision()
    tracer_tools = _tool_map(
        build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=now_utc + timedelta(minutes=1),
            default_since=now_utc - timedelta(hours=1),
            default_lookahead_hours=2,
            allowed_frozen_relay_ids={miner_r1.relay_id, miner_r2.relay_id},
            max_trace_nodes=10,
            max_trace_depth=3,
            relay_repo=relay_repo,
            work_note_service=note_svc,
            event_service=svc_bag["event_svc"],
            decision=decision,
            seed_employee_ids=(alice.employee_id,),
        )
    )
    win_res = await _call_tool(tracer_tools["inspect_employee_window"], employee_id=alice.employee_id)
    assert win_res.result.status == "succeeded"

    peek_res = await _call_tool(tracer_tools["peek_employee_work_notes"], employee_id=alice.employee_id)
    assert peek_res.result.status == "succeeded"
    peeked_items = peek_res.result.tool_result["notes"]
    assert len(peeked_items) == 1
    p0 = peeked_items[0]
    assert p0["note_id"] == miner_note.note_id
    assert p0["relative_path"] == "miner/secret_trace.md"
    assert p0["title"] == secret_title
    assert p0["description"] == secret_desc
    assert len(p0["content"]) == 400

    for leak_reason in (secret_title, secret_desc, secret_tail):
        bad_submit = await _call_tool(
            tracer_tools["submit_trace_result"],
            matched_relay_ids=[miner_r1.relay_id, miner_r2.relay_id],
            edge_attachments=[
                {
                    "child_relay_id": miner_r2.relay_id,
                    "parent_relay_ids": [miner_r1.relay_id],
                    "edge_type": "continue",
                    "reason": f"关联说明：{leak_reason}",
                }
            ],
            title="正常脱敏事件标题",
            summary="正常脱敏事件摘要",
        )
        assert bad_submit.result.status == "failed"
        assert "工作笔记原文" in bad_submit.result.tool_result["reason"]

    ok_submit = await _call_tool(
        tracer_tools["submit_trace_result"],
        matched_relay_ids=[miner_r1.relay_id, miner_r2.relay_id],
        edge_attachments=[
            {
                "child_relay_id": miner_r2.relay_id,
                "parent_relay_ids": [miner_r1.relay_id],
                "edge_type": "continue",
                "reason": "双方围绕排期确认进行了直接回应。",
            }
        ],
        title="排期确认协同",
        summary="两人对齐排期并完成确认。",
    )
    assert ok_submit.result.status == "succeeded"


@pytest.mark.asyncio
async def test_http_work_notes_full_lifecycle(
    isolated_mysql: MySQLResource,
    isolated_redis: RedisResource,
    tmp_path: Path,
) -> None:
    """HTTP 全链路：轻索引列表、公开池、单条读盘、visibility 防泄、活文档 /correct 与 DELETE 幂等。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-t54-h-a",
        display_name="陈清禾",
        auth_subject="sub-t54-h-a",
        wisp_tree_id="tree-t54-h-a",
    )
    bob = await emp_repo.create(
        employee_id="emp-t54-h-b",
        display_name="林知夏",
        auth_subject="sub-t54-h-b",
        wisp_tree_id="tree-t54-h-b",
    )
    sessions = RedisSessionStore(isolated_redis, ttl_seconds=604800)
    alice_tok, *_ = await sessions.create(employee_id=alice.employee_id, auth_subject=alice.auth_subject, provider="web_pin")
    bob_tok, *_ = await sessions.create(employee_id=bob.employee_id, auth_subject=bob.auth_subject, provider="web_pin")

    app = create_app(
        settings=_make_settings(isolated_mysql, isolated_redis, tmp_path),
        manage_db_lifespan=True,
        chat_provider=FakeChatProvider(),
        hy_memory_client_factory=make_fake_hy_memory_factory(FakeHyMemoryClient()),
    )
    async with app.router.lifespan_context(app):
        note_svc: WorkNoteService = app.state.work_note_service
        art_svc: ArtifactService = app.state.artifact_service

        priv_art = (
            await art_svc.upload_artifact(
                alice.employee_id,
                filename="secret_http.txt",
                content_bytes="内部财务机密不可公开".encode("utf-8"),
                mime_type="text/plain",
                visibility="private",
            )
        ).artifact

        note_pub = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="http/doc.md",
                title="接口联调指南",
                description="接口联调说明摘要",
                content="初版正文内容",
                category="process",
                visibility="shareable",
            )
        ).note
        note_priv = (
            await note_svc.create_note(
                alice.employee_id,
                relative_path="http/priv.md",
                title="私密底稿",
                description="私密底稿含机密引用",
                content=f"绑定 {priv_art.artifact_id}",
                visibility="private",
            )
        ).note
        disk_pub = tmp_path / "data" / "work_notes" / alice.employee_id / "http" / "doc.md"

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            ah = {"Authorization": f"Bearer {alice_tok}"}
            bh = {"Authorization": f"Bearer {bob_tok}"}

            # GET /work-notes -> 轻索引 content == ""
            mine = await client.get(f"{_API}/work-notes", headers=ah)
            assert mine.status_code == 200
            mine_items = mine.json()
            assert len(mine_items) == 2
            assert all(it["content"] == "" for it in mine_items)

            # GET /work-notes/public -> 仅 shareable 且 content == ""
            pub = await client.get(f"{_API}/work-notes/public", headers=bh)
            assert pub.status_code == 200
            pub_items = pub.json()
            assert [it["note_id"] for it in pub_items] == [note_pub.note_id]
            assert pub_items[0]["content"] == ""

            # GET /work-notes/{id} -> 读盘正文，跨人 private 404
            assert (await client.get(f"{_API}/work-notes/{note_priv.note_id}", headers=bh)).status_code == 404
            detail = await client.get(f"{_API}/work-notes/{note_pub.note_id}", headers=bh)
            assert detail.status_code == 200
            assert detail.json()["content"] == "初版正文内容"

            # PATCH /visibility -> 夹带隐藏原件被 400 阻断；干净切换成功
            blocked_vis = await client.patch(
                f"{_API}/work-notes/{note_priv.note_id}/visibility",
                headers=ah,
                json={"visibility": "shareable", "expected_version": note_priv.version},
            )
            assert blocked_vis.status_code == 400

            toggled = await client.patch(
                f"{_API}/work-notes/{note_pub.note_id}/visibility",
                headers=ah,
                json={"visibility": "private", "expected_version": note_pub.version},
            )
            assert toggled.status_code == 200
            cur_ver = toggled.json()["version"]
            assert toggled.json()["visibility"] == "private"

            # POST /correct -> 活文档原地覆写递增 version，保 note_id 与 relative_path
            corr = await client.post(
                f"{_API}/work-notes/{note_pub.note_id}/correct",
                headers=ah,
                json={"corrected_content": "二版修订正文", "expected_version": cur_ver},
            )
            assert corr.status_code == 200
            c_body = corr.json()
            assert c_body["previous_note"]["note_id"] == note_pub.note_id
            assert c_body["new_note"]["note_id"] == note_pub.note_id
            assert c_body["new_note"]["relative_path"] == "http/doc.md"
            assert c_body["previous_note"]["content"] == "初版正文内容"
            assert c_body["new_note"]["content"] == "二版修订正文"
            assert c_body["new_note"]["version"] == cur_ver + 1
            assert disk_pub.read_text(encoding="utf-8") == "二版修订正文"
            cur_ver = c_body["new_note"]["version"]

            # DELETE /work-notes/{id} -> 错 version 返 409；对 version 删盘留墓碑；重复幂等 no_change=True
            bad_del = await client.delete(
                f"{_API}/work-notes/{note_pub.note_id}",
                headers=ah,
                params={"expected_version": cur_ver - 1},
            )
            assert bad_del.status_code == 409

            ok_del = await client.delete(
                f"{_API}/work-notes/{note_pub.note_id}",
                headers=ah,
                params={"expected_version": cur_ver},
            )
            assert ok_del.status_code == 200
            assert ok_del.json()["no_change"] is False
            assert not disk_pub.exists()

            rep_del = await client.delete(f"{_API}/work-notes/{note_pub.note_id}", headers=ah)
            assert rep_del.status_code == 200
            assert rep_del.json()["no_change"] is True


# ---------------------------------------------------------------------------
# 6. 盘库事务回滚一致性 & 仓内 data/work_notes/ 零污染检查
# ---------------------------------------------------------------------------


class _FailingCommitWorkNoteRepo(WorkNoteRepository):
    """在 before_commit 落盘/移动后模拟 MySQL 提交失败，验证盘库回滚补偿。"""

    def __init__(self, db: MySQLResource) -> None:
        super().__init__(db)
        self.fail_next_create = False
        self.fail_next_update = False
        self.fail_next_move = False

    async def create_idempotent(self, **kwargs: Any) -> Any:
        orig_hook = kwargs.get("before_commit")
        if self.fail_next_create:
            self.fail_next_create = False

            async def _boom() -> None:
                if orig_hook is not None:
                    await orig_hook()
                raise RuntimeError("simulated_create_commit_failure")

            kwargs["before_commit"] = _boom
        return await super().create_idempotent(**kwargs)

    async def update_content_and_meta(self, **kwargs: Any) -> Any:
        orig_hook = kwargs.get("before_commit")
        if self.fail_next_update:
            self.fail_next_update = False

            async def _boom() -> None:
                if orig_hook is not None:
                    await orig_hook()
                raise RuntimeError("simulated_update_commit_failure")

            kwargs["before_commit"] = _boom
        return await super().update_content_and_meta(**kwargs)

    async def move_path(self, **kwargs: Any) -> Any:
        orig_hook = kwargs.get("before_commit")
        if self.fail_next_move:
            self.fail_next_move = False

            async def _boom() -> None:
                if orig_hook is not None:
                    await orig_hook()
                raise RuntimeError("simulated_move_commit_failure")

            kwargs["before_commit"] = _boom
        return await super().move_path(**kwargs)


@pytest.mark.asyncio
async def test_disk_db_rollback_consistency_and_no_repo_pollution(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """模拟 MySQL 提交失败：create 不留孤儿文件/空目录，edit 恢复原字节，move 移回原路径并清目录。"""
    repo_work_notes = PROJECT_ROOT / "data" / "work_notes"
    had_repo_work_notes = repo_work_notes.exists()

    emp_repo = EmployeeRepository(isolated_mysql)
    emp = await emp_repo.create(
        employee_id="emp-t54-rb",
        display_name="回滚测试员",
        auth_subject="sub-t54-rb",
        wisp_tree_id="tree-t54-rb",
    )
    failing_repo = _FailingCommitWorkNoteRepo(isolated_mysql)
    note_svc = WorkNoteService(
        failing_repo,
        data_dir=tmp_path / "data",
        policy=WispPolicySettings(),
    )
    emp_root = tmp_path / "data" / "work_notes" / emp.employee_id

    # 1) create 提交失败：不留孤儿文件与新建空目录
    failing_repo.fail_next_create = True
    with pytest.raises(Exception):
        await note_svc.create_note(
            emp.employee_id,
            relative_path="orphan/sub/fail.md",
            description="应回滚的笔记",
            content="不应留在磁盘",
        )
    assert not (emp_root / "orphan" / "sub" / "fail.md").exists()
    assert not (emp_root / "orphan").exists()
    assert await note_svc.list_notes(emp.employee_id) == []

    # 先成功创建一份基准文件
    base = (
        await note_svc.create_note(
            emp.employee_id,
            relative_path="keep/origin.md",
            description="基准笔记",
            content="第一行原始字节\n第二行保持不变",
        )
    ).note
    orig_path = emp_root / "keep" / "origin.md"
    orig_bytes = orig_path.read_bytes()

    # 2) edit 提交失败：磁盘恢复原字节，MySQL 版本不变
    failing_repo.fail_next_update = True
    with pytest.raises(Exception):
        await note_svc.edit_note(
            emp.employee_id,
            note_id=base.note_id,
            expected_version=base.version,
            mode="replace_lines",
            start_line=1,
            end_line=1,
            new_text="被回滚的新行",
        )
    assert orig_path.read_bytes() == orig_bytes
    db_after_edit = await failing_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=base.note_id)
    assert db_after_edit is not None and db_after_edit.version == base.version

    # 3) move 提交失败：移回原路径并清理目标空目录，MySQL 路径不变
    failing_repo.fail_next_move = True
    with pytest.raises(Exception):
        await note_svc.move_note(
            emp.employee_id,
            note_id=base.note_id,
            expected_version=base.version,
            new_relative_path="moved_fail/deep/origin.md",
        )
    assert orig_path.is_file()
    assert orig_path.read_bytes() == orig_bytes
    assert not (emp_root / "moved_fail").exists()
    db_after_move = await failing_repo.get_for_owner(owner_employee_id=emp.employee_id, note_id=base.note_id)
    assert db_after_move is not None
    assert db_after_move.relative_path == "keep/origin.md"
    assert db_after_move.version == base.version

    # 4) 仓内 wisp-be/data/work_notes/ 不得被任何离线测试污染创建
    assert not (repo_work_notes / emp.employee_id).exists()
    if not had_repo_work_notes:
        assert not repo_work_notes.exists()


# ---------------------------------------------------------------------------
# 7. T-054 REWORK #1 回归测试：纯合成离线组（rework1_synthetic）+ MySQL 集成组
# ---------------------------------------------------------------------------

import errno
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace

from asyncmy.errors import IntegrityError

from app.agent.wisp.tool import build_read_shareable_work_note_tool
from app.model import (
    ConflictError,
    CreateWorkNoteResult,
    ExternalReferenceRecord,
    NotFoundError,
    PolicyViolationError,
    WithdrawResult,
    WorkNoteRecord,
    ensure_utc_datetime,
    ensure_uuid_v4,
    new_uuid_v4,
)
from app.service import work_note as work_note_service_module
from app.service.errors import ResourceNotFoundError, ServiceError
from app.service.reference import ExternalReferenceService


def _naive_utc(dt: datetime) -> datetime:
    return ensure_utc_datetime(dt).replace(tzinfo=None)  # type: ignore[union-attr]


class _SyntheticWorkNoteRepository:
    """严格贴合 WorkNoteRepository 接口与语义的内存桩（含键集游标、1062 冲突映射、max_updated_at、事务回滚）。"""

    def __init__(
        self,
        *,
        employee_profiles: dict[str, tuple[str, str, tuple[str, ...]]] | None = None,
    ) -> None:
        self._rows: dict[str, WorkNoteRecord] = {}
        self._employee_profiles = employee_profiles or {}
        self._tick = 0
        self.get_for_owner_hook: Callable[[str, str], Awaitable[None]] | None = None
        self.fail_next_withdraw_commit = False
        self.list_for_owner_calls: list[dict[str, Any]] = []
        self.list_public_calls: list[dict[str, Any]] = []
        self.list_bg_calls: list[dict[str, Any]] = []

    def _next_utc(self) -> datetime:
        self._tick += 1
        return datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc) + timedelta(microseconds=self._tick * 1000)

    def _profile(self, employee_id: str) -> tuple[str, str, tuple[str, ...]]:
        return self._employee_profiles.get(employee_id, ("", "", ()))

    def _with_profile(self, rec: WorkNoteRecord) -> WorkNoteRecord:
        name, dept, _aliases = self._profile(rec.employee_id)
        return replace(rec, owner_display_name=name, owner_department=dept)

    def set_timestamps(
        self,
        note_id: str,
        *,
        created_at: datetime | None = None,
        updated_at: datetime | None = None,
    ) -> WorkNoteRecord:
        rec = self._rows[note_id]
        updated = replace(
            rec,
            created_at=ensure_utc_datetime(created_at) if created_at is not None else rec.created_at,  # type: ignore[arg-type]
            updated_at=ensure_utc_datetime(updated_at) if updated_at is not None else rec.updated_at,  # type: ignore[arg-type]
        )
        self._rows[note_id] = updated
        return self._with_profile(updated)

    def mutate_row(self, note_id: str, **changes: Any) -> WorkNoteRecord:
        updated = replace(self._rows[note_id], **changes)
        self._rows[note_id] = updated
        return self._with_profile(updated)

    def raw_record(self, note_id: str) -> WorkNoteRecord | None:
        rec = self._rows.get(note_id)
        return self._with_profile(rec) if rec is not None else None

    async def get_by_idempotency_key(
        self,
        *,
        owner_employee_id: str,
        idempotency_key: str,
    ) -> WorkNoteRecord | None:
        for rec in self._rows.values():
            if rec.employee_id == owner_employee_id and rec.idempotency_key == idempotency_key:
                return self._with_profile(rec)
        return None

    async def count_active_for_owner(self, owner_employee_id: str) -> int:
        return sum(
            1 for rec in self._rows.values() if rec.employee_id == owner_employee_id and rec.withdrawn_at is None
        )

    async def create_idempotent(
        self,
        *,
        owner_employee_id: str,
        idempotency_key: str,
        category: str,
        relative_path: str,
        title: str = "",
        description: str = "",
        sha256: str = "",
        size_bytes: int = 0,
        line_count: int = 0,
        tags: Sequence[str] = (),
        visibility: str = "private",
        source_task_id: str | None = None,
        source_message_id: str | None = None,
        note_id: str | None = None,
        max_files_per_employee: int | None = None,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> CreateWorkNoteResult:
        if visibility not in {"private", "shareable"}:
            raise ValueError(f"非法可见性：{visibility}")
        if not relative_path.strip():
            raise ValueError("relative_path 不能为空")
        if not idempotency_key.strip():
            raise ValueError("idempotency_key 不能为空")
        if max_files_per_employee is not None and int(max_files_per_employee) < 1:
            raise ValueError("max_files_per_employee 必须为正整数")
        nid = ensure_uuid_v4(note_id, field_name="note_id") if note_id else new_uuid_v4()

        existing = await self.get_by_idempotency_key(
            owner_employee_id=owner_employee_id,
            idempotency_key=idempotency_key,
        )
        if existing is not None:
            return CreateWorkNoteResult(note=existing, deduplicated=True)

        try:
            if max_files_per_employee is not None:
                active_count = await self.count_active_for_owner(owner_employee_id)
                if active_count >= int(max_files_per_employee):
                    raise PolicyViolationError(
                        "work_note_limit_exceeded",
                        f"已达到个人工作笔记文件上限（{int(max_files_per_employee)} 份），请先整理或删除旧文件。",
                    )
            for rec in self._rows.values():
                if (
                    rec.employee_id == owner_employee_id
                    and rec.withdrawn_at is None
                    and rec.relative_path == relative_path
                ):
                    raise IntegrityError(
                        1062,
                        f"Duplicate entry '{owner_employee_id}-{relative_path}' for key 'wisp_work_notes.uq_work_notes_emp_active_path'",
                    )
            now = self._next_utc()
            name, dept, _aliases = self._profile(owner_employee_id)
            created = WorkNoteRecord(
                note_id=nid,
                employee_id=owner_employee_id,
                source_task_id=source_task_id,
                source_message_id=source_message_id,
                idempotency_key=idempotency_key,
                category=category,
                relative_path=relative_path,
                title=title,
                description=description,
                sha256=sha256,
                size_bytes=int(size_bytes),
                line_count=int(line_count),
                tags=tuple(tags),
                visibility=visibility,  # type: ignore[arg-type]
                supersedes_note_id=None,
                withdrawn_at=None,
                version=1,
                created_at=now,
                updated_at=now,
                owner_display_name=name,
                owner_department=dept,
                content="",
            )
            if before_commit is not None:
                await before_commit()
            self._rows[nid] = created
            return CreateWorkNoteResult(note=self._with_profile(created), deduplicated=False)
        except IntegrityError as exc:
            if exc.args and exc.args[0] == 1062:
                dup = await self.get_by_idempotency_key(
                    owner_employee_id=owner_employee_id,
                    idempotency_key=idempotency_key,
                )
                if dup is not None:
                    return CreateWorkNoteResult(note=dup, deduplicated=True)
                msg = str(exc.args[1]) if len(exc.args) >= 2 else ""
                if "uq_work_notes_emp_active_path" in msg or "active_path" in msg:
                    raise ConflictError(
                        "note_path_exists",
                        "该路径下已存在未删除的工作笔记，请更换路径或改为编辑现有文件。",
                    ) from None
            raise

    async def get_by_path_for_owner(
        self,
        *,
        owner_employee_id: str,
        relative_path: str,
        include_withdrawn: bool = False,
    ) -> WorkNoteRecord | None:
        matches = [
            rec
            for rec in self._rows.values()
            if rec.employee_id == owner_employee_id
            and rec.relative_path == relative_path
            and (include_withdrawn or rec.withdrawn_at is None)
        ]
        if not matches:
            return None
        matches.sort(
            key=lambda r: (r.withdrawn_at is None, _naive_utc(r.updated_at), r.note_id),
            reverse=True,
        )
        return self._with_profile(matches[0])

    async def get_for_owner(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        include_withdrawn: bool = False,
    ) -> WorkNoteRecord | None:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if self.get_for_owner_hook is not None:
            await self.get_for_owner_hook(owner_employee_id, nid)
        rec = self._rows.get(nid)
        if rec is None or rec.employee_id != owner_employee_id:
            return None
        if not include_withdrawn and rec.withdrawn_at is not None:
            return None
        return self._with_profile(rec)

    async def get_accessible_for_reader(
        self,
        *,
        reader_employee_id: str,
        note_id: str,
    ) -> WorkNoteRecord | None:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        rec = self._rows.get(nid)
        if rec is None or rec.withdrawn_at is not None:
            return None
        if rec.employee_id == reader_employee_id or rec.visibility == "shareable":
            return self._with_profile(rec)
        return None

    async def list_accessible_by_ids(
        self,
        *,
        reader_employee_id: str,
        note_ids: Sequence[str],
        others_only: bool = False,
    ) -> dict[str, WorkNoteRecord]:
        result: dict[str, WorkNoteRecord] = {}
        for raw in note_ids:
            nid = ensure_uuid_v4(raw, field_name="note_id")
            rec = self._rows.get(nid)
            if rec is None or rec.withdrawn_at is not None:
                continue
            if others_only:
                if rec.employee_id != reader_employee_id and rec.visibility == "shareable":
                    result[nid] = self._with_profile(rec)
            elif rec.employee_id == reader_employee_id or rec.visibility == "shareable":
                result[nid] = self._with_profile(rec)
        return result

    def _matches_meta_query(self, rec: WorkNoteRecord, query: str) -> bool:
        needle = query.strip().lower()
        if not needle:
            return True
        if needle in rec.relative_path.lower() or needle in rec.title.lower() or needle in rec.description.lower():
            return True
        return any(needle in tag.lower() for tag in rec.tags)

    def _matches_dir_prefix(self, rec: WorkNoteRecord, dir_prefix: str) -> bool:
        cleaned = dir_prefix.strip().lstrip("/")
        if not cleaned.endswith("/"):
            cleaned += "/"
        return rec.relative_path.startswith(cleaned)

    async def list_public(
        self,
        *,
        query: str | None = None,
        owner_name: str | None = None,
        owner_employee_id: str | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        before_updated_at: datetime | None = None,
        before_note_id: str | None = None,
        limit: int = 30,
    ) -> list[WorkNoteRecord]:
        has_ts = before_updated_at is not None
        has_id = before_note_id is not None and bool(before_note_id.strip())
        if has_ts != has_id:
            raise ValueError("before_updated_at 与 before_note_id 必须成对提供")
        self.list_public_calls.append(
            {
                "before_updated_at": before_updated_at,
                "before_note_id": before_note_id,
                "limit": limit,
            }
        )
        safe_limit = max(1, min(int(limit), 100))
        cursor_ts = _naive_utc(before_updated_at) if has_ts else None  # type: ignore[arg-type]
        cursor_id = before_note_id.strip() if has_id else None  # type: ignore[union-attr]
        rows: list[WorkNoteRecord] = []
        for rec in self._rows.values():
            if rec.visibility != "shareable" or rec.withdrawn_at is not None:
                continue
            if cursor_ts is not None and cursor_id is not None:
                rec_ts = _naive_utc(rec.updated_at)
                if not (rec_ts < cursor_ts or (rec_ts == cursor_ts and rec.note_id < cursor_id)):
                    continue
            if dir_prefix is not None and dir_prefix.strip() and not self._matches_dir_prefix(rec, dir_prefix):
                continue
            if query is not None and query.strip() and not self._matches_meta_query(rec, query):
                continue
            if owner_employee_id is not None and owner_employee_id.strip() and rec.employee_id != owner_employee_id.strip():
                continue
            if category is not None and category.strip() and rec.category != category.strip():
                continue
            if owner_name is not None and owner_name.strip():
                name_needle = owner_name.strip().lower()
                disp, _dept, aliases = self._profile(rec.employee_id)
                if name_needle not in disp.lower() and not any(name_needle in a.lower() for a in aliases):
                    continue
            rows.append(self._with_profile(rec))
        rows.sort(key=lambda r: (_naive_utc(r.updated_at), r.note_id), reverse=True)
        return rows[:safe_limit]

    async def list_for_owner(
        self,
        *,
        owner_employee_id: str,
        visibility: str | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        query: str | None = None,
        since_utc: datetime | None = None,
        until_utc: datetime | None = None,
        before_updated_at: datetime | None = None,
        before_note_id: str | None = None,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        if visibility is not None and visibility not in {"private", "shareable"}:
            raise ValueError(f"非法可见性：{visibility}")
        if since_utc and until_utc and since_utc > until_utc:
            raise ValueError("since_utc 不能晚于 until_utc")
        has_ts = before_updated_at is not None
        has_id = before_note_id is not None and bool(before_note_id.strip())
        if has_ts != has_id:
            raise ValueError("before_updated_at 与 before_note_id 必须成对提供")
        self.list_for_owner_calls.append(
            {
                "before_updated_at": before_updated_at,
                "before_note_id": before_note_id,
                "limit": limit,
            }
        )
        safe_limit = max(1, min(int(limit), 200))
        cursor_ts = _naive_utc(before_updated_at) if has_ts else None  # type: ignore[arg-type]
        cursor_id = before_note_id.strip() if has_id else None  # type: ignore[union-attr]
        rows: list[WorkNoteRecord] = []
        for rec in self._rows.values():
            if rec.employee_id != owner_employee_id or rec.withdrawn_at is not None:
                continue
            if cursor_ts is not None and cursor_id is not None:
                rec_ts = _naive_utc(rec.updated_at)
                if not (rec_ts < cursor_ts or (rec_ts == cursor_ts and rec.note_id < cursor_id)):
                    continue
            if visibility is not None and rec.visibility != visibility:
                continue
            if category and category.strip() and rec.category != category.strip():
                continue
            if dir_prefix is not None and dir_prefix.strip() and not self._matches_dir_prefix(rec, dir_prefix):
                continue
            if query and query.strip() and not self._matches_meta_query(rec, query):
                continue
            if since_utc is not None and _naive_utc(rec.updated_at) < _naive_utc(since_utc):
                continue
            if until_utc is not None and _naive_utc(rec.updated_at) > _naive_utc(until_utc):
                continue
            rows.append(self._with_profile(rec))
        rows.sort(key=lambda r: (_naive_utc(r.updated_at), r.note_id), reverse=True)
        return rows[:safe_limit]

    async def list_for_employee_background(
        self,
        employee_id: str,
        *,
        query: str | None = None,
        category: str | None = None,
        dir_prefix: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        max_updated_at: datetime | None = None,
        include_withdrawn: bool = False,
        limit: int = 50,
    ) -> list[WorkNoteRecord]:
        if not employee_id or not employee_id.strip():
            raise ValueError("employee_id 不能为空")
        if since and until and since > until:
            raise ValueError("since 不能晚于 until")
        self.list_bg_calls.append(
            {
                "employee_id": employee_id,
                "since": since,
                "until": until,
                "max_updated_at": max_updated_at,
                "limit": limit,
            }
        )
        safe_limit = max(1, min(int(limit), 200))
        rows: list[WorkNoteRecord] = []
        for rec in self._rows.values():
            if rec.employee_id != employee_id:
                continue
            if not include_withdrawn and rec.withdrawn_at is not None:
                continue
            if category and category.strip() and rec.category != category.strip():
                continue
            if dir_prefix is not None and dir_prefix.strip() and not self._matches_dir_prefix(rec, dir_prefix):
                continue
            if query and query.strip() and not self._matches_meta_query(rec, query):
                continue
            if since is not None and _naive_utc(rec.created_at) < _naive_utc(since):
                continue
            if until is not None and _naive_utc(rec.created_at) > _naive_utc(until):
                continue
            if max_updated_at is not None and _naive_utc(rec.updated_at) > _naive_utc(max_updated_at):
                continue
            rows.append(self._with_profile(rec))
        rows.sort(key=lambda r: (_naive_utc(r.created_at), r.note_id), reverse=True)
        return rows[:safe_limit]

    async def update_content_and_meta(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
        title: str | None = None,
        description: str | None = None,
        category: str | None = None,
        tags: Sequence[str] | None = None,
        visibility: str | None = None,
        sha256: str | None = None,
        size_bytes: int | None = None,
        line_count: int | None = None,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> WorkNoteRecord:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if visibility is not None and visibility not in {"private", "shareable"}:
            raise ValueError(f"非法可见性：{visibility}")
        current = self._rows.get(nid)
        if current is None or current.employee_id != owner_employee_id:
            raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
        if current.withdrawn_at is not None:
            raise PolicyViolationError("note_withdrawn", "笔记已撤回，无法继续编辑。")
        if current.version != expected_version:
            raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
        updated = replace(
            current,
            title=title if title is not None else current.title,
            description=description if description is not None else current.description,
            category=category if category is not None else current.category,
            tags=tuple(tags) if tags is not None else current.tags,
            visibility=visibility if visibility is not None else current.visibility,  # type: ignore[arg-type]
            sha256=sha256 if sha256 is not None else current.sha256,
            size_bytes=int(size_bytes) if size_bytes is not None else current.size_bytes,
            line_count=int(line_count) if line_count is not None else current.line_count,
            version=current.version + 1,
            updated_at=self._next_utc(),
        )
        if before_commit is not None:
            await before_commit()
        self._rows[nid] = updated
        return self._with_profile(updated)

    async def move_path(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
        new_relative_path: str,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> WorkNoteRecord:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if not new_relative_path.strip():
            raise ValueError("new_relative_path 不能为空")
        current = self._rows.get(nid)
        if current is None or current.employee_id != owner_employee_id:
            raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
        if current.withdrawn_at is not None:
            raise PolicyViolationError("note_withdrawn", "笔记已撤回，无法移动。")
        if current.version != expected_version:
            raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
        for rec in self._rows.values():
            if (
                rec.note_id != nid
                and rec.employee_id == owner_employee_id
                and rec.withdrawn_at is None
                and rec.relative_path == new_relative_path
            ):
                raise ConflictError(
                    "note_path_exists",
                    "目标路径已存在未删除的工作笔记，无法覆盖移动。",
                )
        updated = replace(
            current,
            relative_path=new_relative_path,
            version=current.version + 1,
            updated_at=self._next_utc(),
        )
        if before_commit is not None:
            await before_commit()
        self._rows[nid] = updated
        return self._with_profile(updated)

    async def update_visibility(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        visibility: str,
        expected_version: int,
    ) -> WorkNoteRecord:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        if visibility not in {"private", "shareable"}:
            raise ValueError(f"非法可见性：{visibility}")
        current = self._rows.get(nid)
        if current is None or current.employee_id != owner_employee_id:
            raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
        if current.withdrawn_at is not None:
            raise PolicyViolationError("note_withdrawn", "笔记已撤回，禁止切换可见性。")
        if current.version != expected_version:
            raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
        updated = replace(
            current,
            visibility=visibility,  # type: ignore[arg-type]
            version=current.version + 1,
            updated_at=self._next_utc(),
        )
        self._rows[nid] = updated
        return self._with_profile(updated)

    async def withdraw(
        self,
        *,
        owner_employee_id: str,
        note_id: str,
        expected_version: int,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> WithdrawResult:
        nid = ensure_uuid_v4(note_id, field_name="note_id")
        row = self._rows.get(nid)
        if row is None or row.employee_id != owner_employee_id:
            raise NotFoundError("note_not_found", "笔记不存在或无权限操作。")
        if row.withdrawn_at is not None:
            return WithdrawResult(
                record_id=row.note_id,
                withdrawn_at=row.withdrawn_at,
                version=row.version,
                no_change=True,
            )
        if row.version != expected_version:
            raise ConflictError("note_version_conflict", "笔记版本已变更，请刷新后重试。")
        now = self._next_utc()
        updated = replace(row, withdrawn_at=now, version=row.version + 1, updated_at=now)
        if before_commit is not None:
            await before_commit()
        if self.fail_next_withdraw_commit:
            self.fail_next_withdraw_commit = False
            raise RuntimeError("simulated_withdraw_commit_failure")
        self._rows[nid] = updated
        return WithdrawResult(
            record_id=updated.note_id,
            withdrawn_at=now,
            version=updated.version,
            no_change=False,
        )

    async def list_by_ids_for_background(self, note_ids: Sequence[str]) -> dict[str, WorkNoteRecord]:
        result: dict[str, WorkNoteRecord] = {}
        for raw in note_ids:
            nid = ensure_uuid_v4(raw, field_name="note_id")
            rec = self._rows.get(nid)
            if rec is not None:
                result[nid] = self._with_profile(rec)
        return result


class _SyntheticExternalReferenceRepository:
    """严格贴合 ExternalReferenceRepository 接口的内存桩。"""

    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, str], ExternalReferenceRecord] = {}
        self.delete_calls: list[tuple[str, str, str]] = []

    async def upsert(
        self,
        *,
        employee_id: str,
        ref_type: str,
        ref_id: str,
        source: str,
    ) -> None:
        rid = ensure_uuid_v4(ref_id, field_name="ref_id")
        now = datetime.now(timezone.utc)
        key = (employee_id, ref_type, rid)
        old = self._rows.get(key)
        self._rows[key] = ExternalReferenceRecord(
            employee_id=employee_id,
            ref_type=ref_type,  # type: ignore[arg-type]
            ref_id=rid,
            source=source,  # type: ignore[arg-type]
            created_at=old.created_at if old is not None else now,
            last_referenced_at=now,
        )

    async def delete(
        self,
        *,
        employee_id: str,
        ref_type: str,
        ref_id: str,
    ) -> bool:
        rid = ensure_uuid_v4(ref_id, field_name="ref_id")
        self.delete_calls.append((employee_id, ref_type, rid))
        return self._rows.pop((employee_id, ref_type, rid), None) is not None

    async def delete_many(
        self,
        *,
        employee_id: str,
        keys: Sequence[tuple[str, str]],
    ) -> int:
        deleted = 0
        for ref_type, ref_id in keys:
            if await self.delete(employee_id=employee_id, ref_type=ref_type, ref_id=ref_id):
                deleted += 1
        return deleted

    async def list_for_owner(
        self,
        *,
        employee_id: str,
        ref_type: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> list[ExternalReferenceRecord]:
        items = [
            rec
            for rec in self._rows.values()
            if rec.employee_id == employee_id and (ref_type is None or rec.ref_type == ref_type)
        ]
        items.sort(key=lambda r: (r.last_referenced_at, r.ref_type, r.ref_id), reverse=True)
        return items[offset : offset + limit]


from app.model.text_guard import StreamingFileTextGuard


class _SyntheticNoopArtifactService:
    """仅提供工作笔记/引用测试路径所需最小 ArtifactService 契约。"""

    async def list_sealed_artifact_fingerprints(self, owner_employee_id: str) -> list[tuple[str, tuple[str, ...]]]:
        _ = owner_employee_id
        return []

    async def build_work_note_sealed_guard(
        self,
        owner_employee_id: str,
    ) -> tuple[tuple[str, ...], StreamingFileTextGuard]:
        _ = owner_employee_id
        return (), StreamingFileTextGuard(())

    async def resolve_chat_artifacts(
        self,
        reader_employee_id: str,
        artifact_ids: Sequence[str],
    ) -> tuple[tuple[Any, ...], str, list[Any], str | None]:
        _ = (reader_employee_id, artifact_ids)
        return (), "", [], None


class _SyntheticUnusedDep:
    """占位于本组测试绝不触发的外部依赖槽位。"""


def _make_synthetic_note_stack(
    tmp_path: Path,
    *,
    policy: WispPolicySettings | None = None,
) -> tuple[
    _SyntheticWorkNoteRepository,
    WorkNoteService,
    _SyntheticExternalReferenceRepository,
    ExternalReferenceService,
    _SyntheticNoopArtifactService,
]:
    repo = _SyntheticWorkNoteRepository(
        employee_profiles={
            "emp-syn-alice": ("陈清禾", "研发", ("Qinghe",)),
            "emp-syn-bob": ("林知夏", "产品", ("Zhixia",)),
        }
    )
    art_svc = _SyntheticNoopArtifactService()
    note_svc = WorkNoteService(
        repo,  # type: ignore[arg-type]
        data_dir=tmp_path / "data",
        policy=policy or WispPolicySettings(work_note_max_files_per_employee=500),
        artifact_service=art_svc,  # type: ignore[arg-type]
    )
    ref_repo = _SyntheticExternalReferenceRepository()
    ref_svc = ExternalReferenceService(
        reference_repo=ref_repo,  # type: ignore[arg-type]
        turn_citation_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
        artifact_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
        artifact_service=art_svc,  # type: ignore[arg-type]
        work_note_repo=repo,  # type: ignore[arg-type]
        relay_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
        employee_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
        work_note_service=note_svc,
    )
    return repo, note_svc, ref_repo, ref_svc, art_svc


class _FakeAsyncCursor:
    def __init__(
        self,
        *,
        queries: list[tuple[str, tuple[Any, ...]]],
        fetchone_queue: list[Any] | None = None,
        fetchall_queue: list[list[Any]] | None = None,
        rowcount: int = 1,
    ) -> None:
        self._queries = queries
        self._fetchone_queue = list(fetchone_queue or [])
        self._fetchall_queue = list(fetchall_queue or [])
        self.rowcount = rowcount

    async def __aenter__(self) -> "_FakeAsyncCursor":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        _ = (exc_type, exc, tb)
        return False

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self._queries.append((sql, tuple(params)))

    async def fetchone(self) -> Any:
        return self._fetchone_queue.pop(0) if self._fetchone_queue else None

    async def fetchall(self) -> list[Any]:
        return self._fetchall_queue.pop(0) if self._fetchall_queue else []


class _FakeAsyncConn:
    def __init__(self, cursor: _FakeAsyncCursor) -> None:
        self._cursor = cursor

    async def __aenter__(self) -> "_FakeAsyncConn":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        _ = (exc_type, exc, tb)
        return False

    def cursor(self) -> _FakeAsyncCursor:
        return self._cursor


class _FakeMySQLResource:
    def __init__(
        self,
        *,
        fetchone_queue: list[Any] | None = None,
        fetchall_queue: list[list[Any]] | None = None,
        rowcount: int = 1,
    ) -> None:
        self.queries: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0
        self.rollbacks = 0
        self._fetchone_queue = fetchone_queue or []
        self._fetchall_queue = fetchall_queue or []
        self._rowcount = rowcount

    def _new_cursor(self) -> _FakeAsyncCursor:
        return _FakeAsyncCursor(
            queries=self.queries,
            fetchone_queue=self._fetchone_queue,
            fetchall_queue=self._fetchall_queue,
            rowcount=self._rowcount,
        )

    def connection(self) -> _FakeAsyncConn:
        return _FakeAsyncConn(self._new_cursor())

    class _TxCtx:
        def __init__(self, outer: "_FakeMySQLResource") -> None:
            self._outer = outer
            self._cur = outer._new_cursor()

        async def __aenter__(self) -> _FakeAsyncCursor:
            return self._cur

        async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
            _ = (exc, tb)
            if exc_type is None:
                self._outer.commits += 1
            else:
                self._outer.rollbacks += 1
            return False

    def transaction(self) -> "_FakeMySQLResource._TxCtx":
        return _FakeMySQLResource._TxCtx(self)


class _FailingWithdrawWorkNoteRepo(WorkNoteRepository):
    """在 before_commit 删盘后模拟 MySQL withdraw 提交失败，验证磁盘恢复与事务回滚。"""

    def __init__(self, db: MySQLResource) -> None:
        super().__init__(db)
        self.fail_next_withdraw = False

    async def withdraw(self, **kwargs: Any) -> Any:
        orig_hook = kwargs.get("before_commit")
        if self.fail_next_withdraw:
            self.fail_next_withdraw = False

            async def _boom() -> None:
                if orig_hook is not None:
                    await orig_hook()
                raise RuntimeError("simulated_withdraw_commit_failure")

            kwargs["before_commit"] = _boom
        return await super().withdraw(**kwargs)


@pytest.mark.asyncio
async def test_rework1_synthetic_1a_frozen_avatar_cutoff_blocks_post_cutoff_mutations(
    tmp_path: Path,
) -> None:
    """#1A：created_at<=cutoff 的活文档在 cutoff 后经 edit/move/update_visibility 变更为 updated_at>cutoff 时冻结分身不可见，矿工仍可见。"""
    repo, note_svc, _ref_repo, _ref_svc, art_svc = _make_synthetic_note_stack(tmp_path)
    alice = "emp-syn-alice"
    t_before_create = datetime(2026, 12, 20, 8, 0, 0, tzinfo=timezone.utc)
    cutoff = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
    t_after = datetime(2026, 12, 20, 15, 0, 0, tzinfo=timezone.utc)

    n_stay = (
        await note_svc.create_note(alice, relative_path="fa/stay.md", description="未改", content="保持不变")
    ).note
    n_edit = (
        await note_svc.create_note(alice, relative_path="fa/edit.md", description="待编辑", content="初稿正文")
    ).note
    n_move = (
        await note_svc.create_note(alice, relative_path="fa/move.md", description="待移动", content="移动正文")
    ).note
    n_vis = (
        await note_svc.create_note(alice, relative_path="fa/vis.md", description="待改可见性", content="可见性正文")
    ).note

    for n in (n_stay, n_edit, n_move, n_vis):
        repo.set_timestamps(n.note_id, created_at=t_before_create, updated_at=t_before_create)

    # 模拟在 cutoff 之后分别执行 edit_note / move_note / update_visibility，保留 created_at <= cutoff
    await note_svc.edit_note(
        alice,
        note_id=n_edit.note_id,
        expected_version=n_edit.version,
        mode="replace_snippet",
        old_text="初稿正文",
        new_text="冻结后改写正文",
    )
    repo.set_timestamps(n_edit.note_id, created_at=t_before_create, updated_at=t_after)

    await note_svc.move_note(
        alice,
        note_id=n_move.note_id,
        expected_version=n_move.version,
        new_relative_path="fa/moved_after_cutoff.md",
    )
    repo.set_timestamps(n_move.note_id, created_at=t_before_create, updated_at=t_after)

    await note_svc.update_visibility(
        alice,
        note_id=n_vis.note_id,
        expected_version=n_vis.version,
        visibility="shareable",
    )
    repo.set_timestamps(n_vis.note_id, created_at=t_before_create, updated_at=t_after)

    frozen_tools = _tool_map(
        build_frozen_avatar_custom_tools(
            owner_employee_id=alice,
            work_note_service=note_svc,
            relay_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            employee_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            artifact_service=art_svc,  # type: ignore[arg-type]
            guidance_service=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            guidance_max_active=5,
            cutoff_at=cutoff,
        )
    )

    listed = await _call_tool(frozen_tools["read_owner_work_notes"])
    assert listed.result.status == "succeeded"
    assert [it["note_id"] for it in listed.result.tool_result["notes"]] == [n_stay.note_id]
    assert repo.list_bg_calls[-1]["max_updated_at"] == cutoff

    for mutated_id in (n_edit.note_id, n_move.note_id, n_vis.note_id):
        res = await _call_tool(frozen_tools["inspect_owner_work_note"], note_id=mutated_id)
        assert res.result.status == "failed"
        assert res.result.tool_result["code"] == "note_not_found"

    ok_inspect = await _call_tool(frozen_tools["inspect_owner_work_note"], note_id=n_stay.note_id)
    assert ok_inspect.result.status == "succeeded"
    assert "保持不变" in ok_inspect.result.tool_result["content"]

    # 矿工不传 max_updated_at 时仍按 created_at 可见全部 4 份
    miner_rows = await note_svc.list_notes_for_background(alice, until=cutoff)
    assert {r.note_id for r in miner_rows} == {n_stay.note_id, n_edit.note_id, n_move.note_id, n_vis.note_id}
    assert repo.list_bg_calls[-1]["max_updated_at"] is None


@pytest.mark.asyncio
async def test_rework1_synthetic_1b_read_shareable_rejects_colleague_before_disk_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#1B：受限 read_shareable_work_note 传入同事 shareable note_id 时在读盘前即被拒（读盘次数 == 0）。"""
    _repo, note_svc, _ref_repo, _ref_svc, _art_svc = _make_synthetic_note_stack(tmp_path)
    alice_pub = (
        await note_svc.create_note(
            "emp-syn-alice",
            relative_path="pub/policy.md",
            description="Alice 公开说明",
            content="Alice 公开正文",
            visibility="shareable",
        )
    ).note

    orig_read = work_note_service_module._read_bytes_no_follow
    read_calls = 0

    def _counted_read(path: Path) -> bytes:
        nonlocal read_calls
        read_calls += 1
        return orig_read(path)

    monkeypatch.setattr(work_note_service_module, "_read_bytes_no_follow", _counted_read)

    bob_share_tool = build_read_shareable_work_note_tool(
        owner_employee_id="emp-syn-bob",
        work_note_service=note_svc,
    )
    denied = await _call_tool(bob_share_tool, note_id=alice_pub.note_id)
    assert denied.result.status == "failed"
    assert denied.result.tool_result["code"] == "note_not_found"
    assert read_calls == 0

    alice_share_tool = build_read_shareable_work_note_tool(
        owner_employee_id="emp-syn-alice",
        work_note_service=note_svc,
    )
    allowed = await _call_tool(alice_share_tool, note_id=alice_pub.note_id)
    assert allowed.result.status == "succeeded"
    assert "Alice 公开正文" in allowed.result.tool_result["content"]
    assert read_calls == 1


@pytest.mark.asyncio
async def test_rework1_synthetic_1c_tamper_and_toctou_rejected_everywhere(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#1C：磁盘正文篡改与读盘后并发改索引（version/visibility/sha256/withdrawn/cutoff）均拒绝返回不匹配正文且不误删引用指针。"""
    repo, note_svc, ref_repo, ref_svc, art_svc = _make_synthetic_note_stack(tmp_path)
    alice = "emp-syn-alice"
    bob = "emp-syn-bob"

    note = (
        await note_svc.create_note(
            alice,
            relative_path="verify/doc.md",
            title="TAMPER_META_TOKEN 校验文档",
            description="校验摘要",
            content="LINE_ONE_ORIG\nLINE_TWO_ORIG",
            visibility="shareable",
        )
    ).note
    disk_path = tmp_path / "data" / "work_notes" / alice / "verify" / "doc.md"
    orig_bytes = disk_path.read_bytes()
    cutoff = note.updated_at + timedelta(minutes=5)

    await ref_repo.upsert(employee_id=bob, ref_type="work_note", ref_id=note.note_id, source="viewed")

    alice_g1 = _tool_map(
        build_group1_tools(owner_employee_id=alice, work_note_service=note_svc, artifact_service=art_svc)  # type: ignore[arg-type]
    )
    alice_share_tool = build_read_shareable_work_note_tool(owner_employee_id=alice, work_note_service=note_svc)
    frozen_tools = _tool_map(
        build_frozen_avatar_custom_tools(
            owner_employee_id=alice,
            work_note_service=note_svc,
            relay_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            employee_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            artifact_service=art_svc,  # type: ignore[arg-type]
            guidance_service=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            guidance_max_active=5,
            cutoff_at=cutoff,
        )
    )

    # ① 磁盘篡改：长度与行数都变更，以及等长等行数仅 sha256 失配
    for tampered_bytes in (
        b"TAMPER_BODY_TOKEN\nEXTRA\nLINE",
        b"LINE_ONE_FLIP\nLINE_TWO_ORIG",
    ):
        disk_path.write_bytes(tampered_bytes)

        r_read = await _call_tool(alice_g1["read_work_note"], note_id=note.note_id)
        assert r_read.result.status == "failed"
        assert r_read.result.tool_result["code"] == "note_content_mismatch"

        r_share = await _call_tool(alice_share_tool, note_id=note.note_id)
        assert r_share.result.status == "failed"
        assert r_share.result.tool_result["code"] == "note_content_mismatch"

        with pytest.raises(BusinessConflictError) as exc_acc:
            await note_svc.get_accessible_note(bob, note_id=note.note_id)
        assert exc_acc.value.code == "note_content_mismatch"

        assert await note_svc.search_notes(alice, query="TAMPER_META_TOKEN", scope="mine") == []
        assert await note_svc.search_notes(alice, query="LINE_ONE_ORIG", scope="mine") == []
        assert await note_svc.search_notes(bob, query="TAMPER_META_TOKEN", scope="company_public") == []
        assert await note_svc.search_notes(bob, query="TAMPER_BODY_TOKEN", scope="company_public") == []

        with pytest.raises(BusinessConflictError) as exc_cite:
            await ref_svc.resolve_and_build_chat_citations(bob, note_ids=[note.note_id])
        assert exc_cite.value.code == "note_content_mismatch"
        assert [r.ref_id for r in await ref_repo.list_for_owner(employee_id=bob)] == [note.note_id]

        r_inspect = await _call_tool(frozen_tools["inspect_owner_work_note"], note_id=note.note_id)
        assert r_inspect.result.status == "failed"
        assert r_inspect.result.tool_result["code"] == "note_content_mismatch"

        assert await note_svc.list_notes_for_background(alice, include_content_excerpt=True) == []
        hydrated = note_svc.hydrate_note_content(repo.raw_record(note.note_id))  # type: ignore[arg-type]
        assert hydrated.content == ""

        # edit_note（正文与 shareable update_meta）、correct_note 也拒改篡改文件
        with pytest.raises(BusinessConflictError) as exc_edit:
            await note_svc.edit_note(
                alice,
                note_id=note.note_id,
                expected_version=note.version,
                mode="replace_lines",
                start_line=1,
                end_line=1,
                new_text="X",
            )
        assert exc_edit.value.code == "note_content_mismatch"
        with pytest.raises(BusinessConflictError) as exc_meta:
            await note_svc.edit_note(
                alice,
                note_id=note.note_id,
                expected_version=note.version,
                mode="update_meta",
                description="新摘要",
            )
        assert exc_meta.value.code == "note_content_mismatch"
        with pytest.raises(BusinessConflictError) as exc_corr:
            await note_svc.correct_note(
                alice,
                target_note_id=note.note_id,
                expected_version=note.version,
                corrected_content="新正文",
            )
        assert exc_corr.value.code == "note_content_mismatch"

    # 恢复磁盘字节，但把索引 size_bytes / line_count / sha256 分别破坏，验证同步 hydrate 均拒填正文
    disk_path.write_bytes(orig_bytes)
    base_rec = repo.raw_record(note.note_id)
    assert base_rec is not None
    assert note_svc.hydrate_note_content(replace(base_rec, sha256="")).content == ""
    assert note_svc.hydrate_note_content(replace(base_rec, size_bytes=base_rec.size_bytes + 1)).content == ""
    assert note_svc.hydrate_note_content(replace(base_rec, line_count=base_rec.line_count + 1)).content == ""

    # ② TOCTOU：读盘返回正常字节后、_reverify_record_unchanged 查库前并发修改索引
    orig_read = work_note_service_module._read_bytes_no_follow
    pending_mutation: dict[str, Any] | None = None

    def _toctou_read(path: Path) -> bytes:
        data = orig_read(path)
        nonlocal pending_mutation
        if pending_mutation is not None:
            mut = pending_mutation
            pending_mutation = None
            repo.mutate_row(note.note_id, **mut)
        return data

    monkeypatch.setattr(work_note_service_module, "_read_bytes_no_follow", _toctou_read)

    def _reset_index() -> None:
        repo.mutate_row(
            note.note_id,
            version=note.version,
            sha256=note.sha256,
            size_bytes=note.size_bytes,
            line_count=note.line_count,
            visibility="shareable",
            withdrawn_at=None,
            updated_at=note.updated_at,
        )

    # 2a) version 漂移 -> 全部拒返 note_content_mismatch，引用指针仍保留
    for label, mutation, expected_code in (
        ("version_drift", {"version": note.version + 1}, "note_content_mismatch"),
        ("sha256_drift", {"sha256": "0" * 64}, "note_content_mismatch"),
    ):
        _reset_index()
        pending_mutation = mutation
        r_read = await _call_tool(alice_g1["read_work_note"], note_id=note.note_id)
        assert r_read.result.status == "failed", label
        assert r_read.result.tool_result["code"] == expected_code

        _reset_index()
        pending_mutation = mutation
        r_share = await _call_tool(alice_share_tool, note_id=note.note_id)
        assert r_share.result.status == "failed", label
        assert r_share.result.tool_result["code"] == expected_code

        _reset_index()
        pending_mutation = mutation
        with pytest.raises(BusinessConflictError) as exc_acc:
            await note_svc.get_accessible_note(bob, note_id=note.note_id)
        assert exc_acc.value.code == expected_code

        _reset_index()
        pending_mutation = mutation
        assert await note_svc.search_notes(alice, query="TAMPER_META_TOKEN", scope="mine") == []

        _reset_index()
        pending_mutation = mutation
        assert await note_svc.search_notes(bob, query="TAMPER_META_TOKEN", scope="company_public") == []

        _reset_index()
        pending_mutation = mutation
        with pytest.raises(BusinessConflictError) as exc_cite:
            await ref_svc.resolve_and_build_chat_citations(bob, note_ids=[note.note_id])
        assert exc_cite.value.code == expected_code
        assert [r.ref_id for r in await ref_repo.list_for_owner(employee_id=bob)] == [note.note_id]

        _reset_index()
        pending_mutation = mutation
        r_ins = await _call_tool(frozen_tools["inspect_owner_work_note"], note_id=note.note_id)
        assert r_ins.result.status == "failed", label
        assert r_ins.result.tool_result["code"] == expected_code

        _reset_index()
        pending_mutation = mutation
        assert await note_svc.list_notes_for_background(alice, include_content_excerpt=True) == []

    # 2b) visibility 并发改为 private -> 读者侧 note_not_found 且懒删引用指针
    _reset_index()
    pending_mutation = {"visibility": "private"}
    r_share_priv = await _call_tool(alice_share_tool, note_id=note.note_id)
    assert r_share_priv.result.status == "failed"
    assert r_share_priv.result.tool_result["code"] == "note_not_found"

    _reset_index()
    pending_mutation = {"visibility": "private"}
    with pytest.raises(ResourceNotFoundError) as exc_bob_priv:
        await note_svc.get_accessible_note(bob, note_id=note.note_id)
    assert exc_bob_priv.value.code == "note_not_found"

    _reset_index()
    pending_mutation = {"visibility": "private"}
    assert await note_svc.search_notes(bob, query="TAMPER_META_TOKEN", scope="company_public") == []

    _reset_index()
    pending_mutation = {"visibility": "private"}
    with pytest.raises(ResourceNotFoundError) as exc_cite_priv:
        await ref_svc.resolve_and_build_chat_citations(bob, note_ids=[note.note_id])
    assert exc_cite_priv.value.code == "note_not_found"
    assert await ref_repo.list_for_owner(employee_id=bob) == []

    # 2c) 读盘后并发超过 cutoff -> 冻结分身拒绝
    _reset_index()
    pending_mutation = {"updated_at": cutoff + timedelta(seconds=10)}
    r_ins_cut = await _call_tool(frozen_tools["inspect_owner_work_note"], note_id=note.note_id)
    assert r_ins_cut.result.status == "failed"
    assert r_ins_cut.result.tool_result["code"] == "note_not_found"

    # 2d) 读盘后并发撤回 -> 全链路 note_not_found，并清理重新写入的指针
    await ref_repo.upsert(employee_id=bob, ref_type="work_note", ref_id=note.note_id, source="viewed")
    _reset_index()
    pending_mutation = {"withdrawn_at": datetime.now(timezone.utc)}
    with pytest.raises(ResourceNotFoundError) as exc_cite_wd:
        await ref_svc.resolve_and_build_chat_citations(bob, note_ids=[note.note_id])
    assert exc_cite_wd.value.code == "note_not_found"
    assert await ref_repo.list_for_owner(employee_id=bob) == []


@pytest.mark.asyncio
async def test_rework1_synthetic_2_replace_snippet_overlapping_rejected(tmp_path: Path) -> None:
    """#2：replace_snippet 重叠子串命中（aaa/aa、ababa/aba）在服务层抛 snippet_match_error，工具层 correctable，盘库不变。"""
    repo, note_svc, _ref_repo, _ref_svc, art_svc = _make_synthetic_note_stack(tmp_path)
    alice = "emp-syn-alice"
    tools = _tool_map(
        build_group1_tools(owner_employee_id=alice, work_note_service=note_svc, artifact_service=art_svc)  # type: ignore[arg-type]
    )

    for rel_path, body, needle in (
        ("ov/aaa.md", "aaa", "aa"),
        ("ov/ababa.md", "ababa", "aba"),
    ):
        created = (
            await note_svc.create_note(alice, relative_path=rel_path, description="重叠测试", content=body)
        ).note
        disk_path = tmp_path / "data" / "work_notes" / alice / rel_path
        snap_bytes = disk_path.read_bytes()

        with pytest.raises(InvalidInputError) as exc_svc:
            await note_svc.edit_note(
                alice,
                note_id=created.note_id,
                expected_version=created.version,
                mode="replace_snippet",
                old_text=needle,
                new_text="X",
            )
        assert exc_svc.value.code == "snippet_match_error"
        assert "2" in exc_svc.value.message

        tool_res = await _call_tool(
            tools["edit_work_note"],
            note_id=created.note_id,
            expected_version=created.version,
            mode="replace_snippet",
            old_text=needle,
            new_text="X",
        )
        assert tool_res.result.status == "failed"
        assert tool_res.result.failure_mode == "correctable"
        assert tool_res.result.tool_result["code"] == "snippet_match_error"
        assert disk_path.read_bytes() == snap_bytes
        db_now = await repo.get_for_owner(owner_employee_id=alice, note_id=created.note_id)
        assert db_now is not None
        assert db_now.version == created.version
        assert db_now.sha256 == created.sha256

    # 精确唯一命中仍正常替换
    n_ok = (await note_svc.create_note(alice, relative_path="ov/ok.md", description="唯一命中", content="aaa")).note
    updated = await note_svc.edit_note(
        alice,
        note_id=n_ok.note_id,
        expected_version=n_ok.version,
        mode="replace_snippet",
        old_text="aaa",
        new_text="bbb",
    )
    assert updated.content == "bbb"


@pytest.mark.asyncio
async def test_rework1_synthetic_3_auto_key_recreate_and_explicit_idempotency(tmp_path: Path) -> None:
    """#3：无显式 idempotency_key（含/不含 source_task_id）及 append_note 删除后同路径同正文重建返全新 ID 且可读；显式键仍幂等。"""
    _repo, note_svc, _ref_repo, _ref_svc, _art_svc = _make_synthetic_note_stack(tmp_path)
    alice = "emp-syn-alice"

    for idx, src_task in enumerate((None, "task-rework1-src")):
        rel = f"recreate/foo_{idx}.md"
        r1 = await note_svc.create_note(
            alice,
            relative_path=rel,
            description="同路径重建测试",
            content="完全相同正文",
            source_task_id=src_task,
        )
        assert r1.deduplicated is False
        await note_svc.delete_note(alice, note_id=r1.note.note_id, expected_version=r1.note.version)

        r2 = await note_svc.create_note(
            alice,
            relative_path=rel,
            description="同路径重建测试",
            content="完全相同正文",
            source_task_id=src_task,
        )
        assert r2.deduplicated is False
        assert r2.note.note_id != r1.note.note_id
        assert r2.note.withdrawn_at is None
        sliced = await note_svc.read_note(alice, note_id=r2.note.note_id)
        assert sliced.raw_text == "完全相同正文"

    # append_note 无显式键：同路径同正文删除后重建
    a1 = await note_svc.append_note(
        alice,
        relative_path="recreate/append.md",
        description="append 重建",
        content="append 相同正文",
    )
    assert a1.deduplicated is False
    await note_svc.delete_note(alice, note_id=a1.note.note_id, expected_version=a1.note.version)

    a2 = await note_svc.append_note(
        alice,
        relative_path="recreate/append.md",
        description="append 重建",
        content="append 相同正文",
    )
    assert a2.deduplicated is False
    assert a2.note.note_id != a1.note.note_id
    assert a2.note.withdrawn_at is None
    assert (await note_svc.read_note(alice, note_id=a2.note.note_id)).raw_text == "append 相同正文"

    # 显式 idempotency_key 重试始终返回 deduplicated=True 与原 note_id（含已撤回墓碑）
    e1 = await note_svc.create_note(
        alice,
        relative_path="recreate/explicit.md",
        description="显式幂等",
        content="显式正文",
        idempotency_key="explicit-rw1-key",
    )
    assert e1.deduplicated is False
    e_retry = await note_svc.create_note(
        alice,
        relative_path="recreate/explicit.md",
        description="显式幂等",
        content="显式正文",
        idempotency_key="explicit-rw1-key",
    )
    assert e_retry.deduplicated is True
    assert e_retry.note.note_id == e1.note.note_id

    await note_svc.delete_note(alice, note_id=e1.note.note_id, expected_version=e1.note.version)
    e_after_del = await note_svc.create_note(
        alice,
        relative_path="recreate/explicit.md",
        description="显式幂等",
        content="显式正文",
        idempotency_key="explicit-rw1-key",
    )
    assert e_after_del.deduplicated is True
    assert e_after_del.note.note_id == e1.note.note_id
    assert e_after_del.note.withdrawn_at is not None


@pytest.mark.asyncio
async def test_rework1_synthetic_4_search_notes_keyset_pagination_and_ties(tmp_path: Path) -> None:
    """#4：mine(210) 与 company_public(110) 跨多批 100 边界命中唯一最旧项，同 updated_at 靠 note_id DESC 不漏不重。"""
    repo, note_svc, _ref_repo, _ref_svc, _art_svc = _make_synthetic_note_stack(tmp_path)
    alice = "emp-syn-alice"
    bob = "emp-syn-bob"
    base_ts = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    tie_ts_100 = base_ts + timedelta(seconds=110)
    tie_ts_200 = base_ts + timedelta(seconds=10)

    # 创建 210 份 mine 笔记；第 0 份最旧且唯一含 UNIQUE_MINE_OLDEST
    mine_notes: list[WorkNoteRecord] = []
    mine_tied_ids: set[str] = set()
    for i in range(210):
        body = f"正文填充 {i}"
        if i == 0:
            body += " UNIQUE_MINE_OLDEST"
        if i in {0, 105, 106, 107, 209}:
            body += " SHARED_MINE_HIT"
        created = (
            await note_svc.create_note(
                alice,
                relative_path=f"mine/n_{i:03d}.md",
                description=f"mine 摘要 {i}",
                content=body,
                visibility="private",
            )
        ).note
        if 105 <= i <= 114:
            # 跨越第一批(100)与第二批边界的 10 条同 updated_at
            repo.set_timestamps(created.note_id, updated_at=tie_ts_100)
            if 105 <= i <= 107:
                mine_tied_ids.add(created.note_id)
        elif 5 <= i <= 14:
            # 跨越第二批(200)与第三批边界的 10 条同 updated_at
            repo.set_timestamps(created.note_id, updated_at=tie_ts_200)
        else:
            repo.set_timestamps(created.note_id, updated_at=base_ts + timedelta(seconds=i))
        mine_notes.append(created)

    repo.list_for_owner_calls.clear()
    hit_oldest_mine = await note_svc.search_notes(alice, query="UNIQUE_MINE_OLDEST", scope="mine", limit=1)
    assert len(hit_oldest_mine) == 1
    assert hit_oldest_mine[0].note.note_id == mine_notes[0].note_id
    assert len(repo.list_for_owner_calls) == 3

    multi_lim2 = await note_svc.search_notes(alice, query="SHARED_MINE_HIT", scope="mine", limit=2)
    assert len(multi_lim2) == 2

    multi_all = await note_svc.search_notes(alice, query="SHARED_MINE_HIT", scope="mine", limit=20)
    found_mine_ids = [h.note.note_id for h in multi_all]
    assert len(found_mine_ids) == 5
    assert len(set(found_mine_ids)) == 5
    assert mine_tied_ids.issubset(set(found_mine_ids))

    # 创建 110 份 company_public 笔记；跨 100 批边界含相同 updated_at，唯一命中在最旧第 0 份
    pub_notes: list[WorkNoteRecord] = []
    pub_tie_ts = base_ts + timedelta(seconds=500)
    pub_tied_ids: set[str] = set()
    for i in range(110):
        body = f"公开填充 {i}"
        if i == 0:
            body += " UNIQUE_PUB_OLDEST"
        if i in {0, 8, 9, 10, 109}:
            body += " SHARED_PUB_HIT"
        created = (
            await note_svc.create_note(
                alice,
                relative_path=f"pub/p_{i:03d}.md",
                description=f"pub 摘要 {i}",
                content=body,
                visibility="shareable",
            )
        ).note
        if 5 <= i <= 14:
            repo.set_timestamps(created.note_id, updated_at=pub_tie_ts)
            if 8 <= i <= 10:
                pub_tied_ids.add(created.note_id)
        else:
            repo.set_timestamps(created.note_id, updated_at=base_ts + timedelta(seconds=490 + i))
        pub_notes.append(created)

    repo.list_public_calls.clear()
    hit_oldest_pub = await note_svc.search_notes(bob, query="UNIQUE_PUB_OLDEST", scope="company_public", limit=1)
    assert len(hit_oldest_pub) == 1
    assert hit_oldest_pub[0].note.note_id == pub_notes[0].note_id
    assert len(repo.list_public_calls) == 2

    pub_lim2 = await note_svc.search_notes(bob, query="SHARED_PUB_HIT", scope="company_public", limit=2)
    assert len(pub_lim2) == 2

    pub_all = await note_svc.search_notes(bob, query="SHARED_PUB_HIT", scope="company_public", limit=20)
    found_pub_ids = [h.note.note_id for h in pub_all]
    assert len(found_pub_ids) == 5
    assert len(set(found_pub_ids)) == 5
    assert pub_tied_ids.issubset(set(found_pub_ids))


@pytest.mark.asyncio
async def test_rework1_synthetic_5_delete_failure_rollback_recreate_and_symlink(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#5：unlink OSError 抛 500 回滚保留盘库；重试删除后重建同路径再删旧 ID 返 no_change=True 不误删新文件；提交失败恢复字节；symlink 安全跳过。"""
    repo, note_svc, _ref_repo, _ref_svc, _art_svc = _make_synthetic_note_stack(tmp_path)
    alice = "emp-syn-alice"
    emp_root = tmp_path / "data" / "work_notes" / alice

    # ① Path.unlink 抛 OSError
    n1 = (
        await note_svc.create_note(alice, relative_path="del/sub/a.md", description="删除测试", content="原始A")
    ).note
    path1 = emp_root / "del" / "sub" / "a.md"
    bytes1 = path1.read_bytes()
    orig_unlink = Path.unlink
    fail_unlink_once = True

    def _flaky_unlink(self: Path, missing_ok: bool = False) -> None:
        if fail_unlink_once and self == path1:
            raise OSError(errno.EACCES, "permission denied")
        orig_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", _flaky_unlink)

    with pytest.raises(ServiceError) as exc_del:
        await note_svc.delete_note(alice, note_id=n1.note_id, expected_version=n1.version)
    assert exc_del.value.code == "note_file_delete_failed"
    assert exc_del.value.status_code == 500
    assert path1.read_bytes() == bytes1
    assert repo.raw_record(n1.note_id).withdrawn_at is None  # type: ignore[union-attr]

    # 解除故障重试 -> 删盘清目录
    fail_unlink_once = False
    res_ok = await note_svc.delete_note(alice, note_id=n1.note_id, expected_version=n1.version)
    assert res_ok.no_change is False
    assert not path1.exists()
    assert not (emp_root / "del").exists()
    assert emp_root.is_dir()

    # 同路径重建新笔记，旧 note_id 再次 delete 返回 no_change=True 且新文件无损
    n2 = (
        await note_svc.create_note(alice, relative_path="del/sub/a.md", description="新笔记", content="新内容B")
    ).note
    assert n2.note_id != n1.note_id
    new_bytes = path1.read_bytes()
    old_del_again = await note_svc.delete_note(alice, note_id=n1.note_id, expected_version=n1.version)
    assert old_del_again.no_change is True
    assert path1.read_bytes() == new_bytes
    assert (await note_svc.read_note(alice, note_id=n2.note_id)).raw_text == "新内容B"

    # ② unlink 后提交失败 -> 磁盘恢复原字节且库回滚未撤回
    repo.fail_next_withdraw_commit = True
    with pytest.raises(ServiceError) as exc_commit:
        await note_svc.delete_note(alice, note_id=n2.note_id, expected_version=n2.version)
    assert exc_commit.value.code == "internal_error"
    assert exc_commit.value.status_code == 500
    assert isinstance(exc_commit.value.__cause__, RuntimeError)
    assert path1.read_bytes() == new_bytes
    assert repo.raw_record(n2.note_id).withdrawn_at is None  # type: ignore[union-attr]

    # ③ 文件 symlink 与父目录 symlink 安全跳过删盘但提交墓碑
    outside_file = tmp_path / "outside_rw1.md"
    sentinel = b"OUTSIDE_SENTINEL_RW1"
    outside_file.write_bytes(sentinel)
    outside_dir = tmp_path / "outside_dir_rw1"
    outside_dir.mkdir()
    outside_leaf = outside_dir / "leaf.md"
    outside_leaf.write_bytes(sentinel)

    n_sym_file = (
        await note_svc.create_note(alice, relative_path="sym/file.md", description="文件软链", content="待替换")
    ).note
    sym_file_path = emp_root / "sym" / "file.md"
    sym_file_path.unlink()
    sym_file_path.symlink_to(outside_file)
    res_sym_file = await note_svc.delete_note(alice, note_id=n_sym_file.note_id, expected_version=n_sym_file.version)
    assert res_sym_file.no_change is False
    assert sym_file_path.is_symlink()
    assert outside_file.read_bytes() == sentinel
    assert (emp_root / "sym").exists()

    n_sym_dir = (
        await note_svc.create_note(alice, relative_path="symdir/leaf.md", description="目录软链", content="待替换目录")
    ).note
    sym_dir_path = emp_root / "symdir"
    (sym_dir_path / "leaf.md").unlink()
    sym_dir_path.rmdir()
    sym_dir_path.symlink_to(outside_dir)
    res_sym_dir = await note_svc.delete_note(alice, note_id=n_sym_dir.note_id, expected_version=n_sym_dir.version)
    assert res_sym_dir.no_change is False
    assert sym_dir_path.is_symlink()
    assert outside_leaf.read_bytes() == sentinel


@pytest.mark.asyncio
async def test_rework1_synthetic_repo_sql_and_withdraw_hook_semantics() -> None:
    """仓储 SQL 与 withdraw(before_commit) 语义单测（纯伪异步 DB/Cursor，零真实连接）。"""
    t_since = datetime(2026, 12, 19, 8, 0, 0, tzinfo=timezone.utc)
    t_until = datetime(2026, 12, 20, 8, 0, 0, tzinfo=timezone.utc)
    t_max_upd = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
    nid = new_uuid_v4()

    # 1) list_for_employee_background 生成 n.updated_at <= %s（保留 created_at 的 since/until）
    db_bg = _FakeMySQLResource(fetchall_queue=[[]])
    repo_bg = WorkNoteRepository(db_bg)  # type: ignore[arg-type]
    await repo_bg.list_for_employee_background(
        "emp-sql",
        since=t_since,
        until=t_until,
        max_updated_at=t_max_upd,
    )
    sql_bg, params_bg = db_bg.queries[0]
    assert "n.created_at >= %s" in sql_bg
    assert "n.created_at <= %s" in sql_bg
    assert "n.updated_at <= %s" in sql_bg
    assert _naive_utc(t_since) in params_bg
    assert _naive_utc(t_until) in params_bg
    assert _naive_utc(t_max_upd) in params_bg

    # 2) list_for_owner / list_public 键集游标 SQL 与成对校验
    for method_name, kwargs in (
        ("list_for_owner", {"owner_employee_id": "emp-sql"}),
        ("list_public", {}),
    ):
        db_cur = _FakeMySQLResource(fetchall_queue=[[]])
        repo_cur = WorkNoteRepository(db_cur)  # type: ignore[arg-type]
        await getattr(repo_cur, method_name)(
            before_updated_at=t_max_upd,
            before_note_id=f"  {nid}  ",
            **kwargs,
        )
        sql_c, params_c = db_cur.queries[0]
        assert "(n.updated_at < %s OR (n.updated_at = %s AND n.note_id < %s))" in sql_c
        assert (_naive_utc(t_max_upd), _naive_utc(t_max_upd), nid) == params_c[-4:-1]

        with pytest.raises(ValueError):
            await getattr(repo_cur, method_name)(before_updated_at=t_max_upd, **kwargs)
        with pytest.raises(ValueError):
            await getattr(repo_cur, method_name)(before_note_id=nid, **kwargs)
        with pytest.raises(ValueError):
            await getattr(repo_cur, method_name)(before_updated_at=t_max_upd, before_note_id="   ", **kwargs)

    # 3) withdraw(before_commit)：成功触发回调后提交；回调失败自动回滚；已撤回 no_change=True 不触发回调
    active_row = [None] * 19
    active_row[0] = nid
    active_row[15] = None
    active_row[16] = 3
    now_naive = _naive_utc(t_max_upd)

    events: list[str] = []

    async def _ok_hook() -> None:
        events.append("hook_called")

    db_ok = _FakeMySQLResource(fetchone_queue=[tuple(active_row), (nid, now_naive, 4)], rowcount=1)
    repo_ok = WorkNoteRepository(db_ok)  # type: ignore[arg-type]
    wd_ok = await repo_ok.withdraw(
        owner_employee_id="emp-sql",
        note_id=nid,
        expected_version=3,
        before_commit=_ok_hook,
    )
    assert wd_ok.no_change is False
    assert wd_ok.version == 4
    assert events == ["hook_called"]
    assert db_ok.commits == 1
    assert db_ok.rollbacks == 0

    async def _fail_hook() -> None:
        raise RuntimeError("hook_boom")

    db_fail = _FakeMySQLResource(fetchone_queue=[tuple(active_row), (nid, now_naive, 4)], rowcount=1)
    repo_fail = WorkNoteRepository(db_fail)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="hook_boom"):
        await repo_fail.withdraw(
            owner_employee_id="emp-sql",
            note_id=nid,
            expected_version=3,
            before_commit=_fail_hook,
        )
    assert db_fail.commits == 0
    assert db_fail.rollbacks == 1

    withdrawn_row = list(active_row)
    withdrawn_row[15] = now_naive
    withdrawn_row[16] = 4
    db_wd = _FakeMySQLResource(fetchone_queue=[tuple(withdrawn_row)], rowcount=0)
    repo_wd = WorkNoteRepository(db_wd)  # type: ignore[arg-type]
    called_on_tombstone = False

    async def _should_not_run() -> None:
        nonlocal called_on_tombstone
        called_on_tombstone = True

    wd_noop = await repo_wd.withdraw(
        owner_employee_id="emp-sql",
        note_id=nid,
        expected_version=3,
        before_commit=_should_not_run,
    )
    assert wd_noop.no_change is True
    assert wd_noop.version == 4
    assert called_on_tombstone is False
    assert len(db_wd.queries) == 1


# ---------------------------------------------------------------------------
# 8. T-054 REWORK #1 MySQL 8.4 隔离集成回归（供审计端独占串行全量运行，本轮不执行）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_rework1_mysql_1a_frozen_avatar_cutoff_after_mutation(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """真实 MySQL #1A：created_at <= cutoff < updated_at（edit/move/update_visibility）被冻结分身拒绝。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-1a",
        display_name="陈清禾",
        auth_subject="sub-rw1-1a",
        wisp_tree_id="tree-rw1-1a",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]
    t_early = datetime(2026, 12, 20, 8, 0, 0, tzinfo=timezone.utc)
    cutoff = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
    t_late = datetime(2026, 12, 20, 15, 0, 0, tzinfo=timezone.utc)

    stay = (await note_svc.create_note(alice.employee_id, relative_path="m1a/stay.md", description="未改", content="安全正文")).note
    edited = (await note_svc.create_note(alice.employee_id, relative_path="m1a/edit.md", description="待改", content="旧文")).note
    moved = (await note_svc.create_note(alice.employee_id, relative_path="m1a/move.md", description="待移", content="移动文")).note
    vis = (await note_svc.create_note(alice.employee_id, relative_path="m1a/vis.md", description="待公开", content="可见文")).note

    await note_svc.edit_note(alice.employee_id, note_id=edited.note_id, expected_version=edited.version, mode="replace_snippet", old_text="旧文", new_text="新文")
    await note_svc.move_note(alice.employee_id, note_id=moved.note_id, expected_version=moved.version, new_relative_path="m1a/moved.md")
    await note_svc.update_visibility(alice.employee_id, note_id=vis.note_id, expected_version=vis.version, visibility="shareable")

    async with isolated_mysql.transaction() as cur:
        await cur.execute(
            "UPDATE wisp_work_notes SET created_at = %s, updated_at = %s WHERE note_id = %s",
            (_naive_utc(t_early), _naive_utc(t_early), stay.note_id),
        )
        for nid in (edited.note_id, moved.note_id, vis.note_id):
            await cur.execute(
                "UPDATE wisp_work_notes SET created_at = %s, updated_at = %s WHERE note_id = %s",
                (_naive_utc(t_early), _naive_utc(t_late), nid),
            )

    frozen_tools = _tool_map(
        build_frozen_avatar_custom_tools(
            owner_employee_id=alice.employee_id,
            work_note_service=note_svc,
            relay_repo=svc_bag["relay_repo"],
            employee_repo=svc_bag["emp_repo"],
            artifact_service=svc_bag["art_svc"],
            guidance_service=svc_bag["guide_svc"],
            guidance_max_active=5,
            cutoff_at=cutoff,
        )
    )
    listed = await _call_tool(frozen_tools["read_owner_work_notes"])
    assert [it["note_id"] for it in listed.result.tool_result["notes"]] == [stay.note_id]
    for nid in (edited.note_id, moved.note_id, vis.note_id):
        res = await _call_tool(frozen_tools["inspect_owner_work_note"], note_id=nid)
        assert res.result.status == "failed"
        assert res.result.tool_result["code"] == "note_not_found"

    miner_rows = await note_svc.list_notes_for_background(alice.employee_id, until=cutoff)
    assert {r.note_id for r in miner_rows} == {stay.note_id, edited.note_id, moved.note_id, vis.note_id}


@pytest.mark.asyncio
async def test_rework1_mysql_1b_1c_owner_only_no_disk_and_tamper_rejected(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """真实 MySQL #1B/#1C：受限拒读同事零读盘 + 磁盘篡改拒返且不误删引用指针。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-1bc-a",
        display_name="陈清禾",
        auth_subject="sub-rw1-1bc-a",
        wisp_tree_id="tree-rw1-1bc-a",
    )
    bob = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-1bc-b",
        display_name="林知夏",
        auth_subject="sub-rw1-1bc-b",
        wisp_tree_id="tree-rw1-1bc-b",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]
    pub = (
        await note_svc.create_note(
            alice.employee_id,
            relative_path="pub/rw1.md",
            title="RW1_META_NEEDLE",
            description="公开校验",
            content="原始公开正文",
            visibility="shareable",
        )
    ).note
    await svc_bag["ref_repo"].upsert(employee_id=bob.employee_id, ref_type="work_note", ref_id=pub.note_id, source="viewed")

    orig_read = work_note_service_module._read_bytes_no_follow
    read_calls = 0

    def _counted_read(path: Path) -> bytes:
        nonlocal read_calls
        read_calls += 1
        return orig_read(path)

    monkeypatch.setattr(work_note_service_module, "_read_bytes_no_follow", _counted_read)

    bob_share = build_read_shareable_work_note_tool(owner_employee_id=bob.employee_id, work_note_service=note_svc)
    denied = await _call_tool(bob_share, note_id=pub.note_id)
    assert denied.result.status == "failed"
    assert denied.result.tool_result["code"] == "note_not_found"
    assert read_calls == 0

    # 篡改磁盘正文后验证全链路拒返并保留引用指针
    disk_path = tmp_path / "data" / "work_notes" / alice.employee_id / "pub" / "rw1.md"
    disk_path.write_bytes(b"TAMPERED_MYSQL_BODY")

    ref_svc = ExternalReferenceService(
        reference_repo=svc_bag["ref_repo"],
        turn_citation_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
        artifact_repo=svc_bag["art_repo"],
        artifact_service=svc_bag["art_svc"],
        work_note_repo=svc_bag["note_repo"],
        relay_repo=svc_bag["relay_repo"],
        employee_repo=svc_bag["emp_repo"],
        work_note_service=note_svc,
    )
    with pytest.raises(BusinessConflictError) as exc_r:
        await note_svc.read_note(bob.employee_id, note_id=pub.note_id)
    assert exc_r.value.code == "note_content_mismatch"
    with pytest.raises(BusinessConflictError) as exc_c:
        await ref_svc.resolve_and_build_chat_citations(bob.employee_id, note_ids=[pub.note_id])
    assert exc_c.value.code == "note_content_mismatch"
    assert [r.ref_id for r in await svc_bag["ref_repo"].list_for_owner(employee_id=bob.employee_id)] == [pub.note_id]
    assert await note_svc.search_notes(bob.employee_id, query="RW1_META_NEEDLE", scope="company_public") == []
    assert note_svc.hydrate_note_content(pub).content == ""


@pytest.mark.asyncio
async def test_rework1_mysql_2_replace_snippet_overlap_rejected(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """真实 MySQL #2：aaa/aa 重叠子串拒改（correctable）且盘库不变。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-2",
        display_name="陈清禾",
        auth_subject="sub-rw1-2",
        wisp_tree_id="tree-rw1-2",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]
    note = (await note_svc.create_note(alice.employee_id, relative_path="ov/aaa.md", description="重叠", content="aaa")).note
    disk_path = tmp_path / "data" / "work_notes" / alice.employee_id / "ov" / "aaa.md"
    snap = disk_path.read_bytes()

    tools = _tool_map(
        build_group1_tools(owner_employee_id=alice.employee_id, work_note_service=note_svc, artifact_service=svc_bag["art_svc"])
    )
    res = await _call_tool(
        tools["edit_work_note"],
        note_id=note.note_id,
        expected_version=note.version,
        mode="replace_snippet",
        old_text="aa",
        new_text="x",
    )
    assert res.result.status == "failed"
    assert res.result.failure_mode == "correctable"
    assert res.result.tool_result["code"] == "snippet_match_error"
    assert disk_path.read_bytes() == snap
    db_now = await svc_bag["note_repo"].get_for_owner(owner_employee_id=alice.employee_id, note_id=note.note_id)
    assert db_now is not None and db_now.version == note.version and db_now.sha256 == note.sha256


@pytest.mark.asyncio
async def test_rework1_mysql_3_auto_key_recreate_and_explicit_idempotency(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """真实 MySQL #3：无显式键删除后同路径同正文重建返全新 ID 可读；显式键重试仍幂等。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-3",
        display_name="陈清禾",
        auth_subject="sub-rw1-3",
        wisp_tree_id="tree-rw1-3",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]

    for idx, task_id in enumerate((None, "task-rw1-mysql")):
        rel = f"rec/foo_{idx}.md"
        r1 = await note_svc.create_note(alice.employee_id, relative_path=rel, description="重建", content="同正文", source_task_id=task_id)
        await note_svc.delete_note(alice.employee_id, note_id=r1.note.note_id, expected_version=r1.note.version)
        r2 = await note_svc.create_note(alice.employee_id, relative_path=rel, description="重建", content="同正文", source_task_id=task_id)
        assert r2.deduplicated is False and r2.note.note_id != r1.note.note_id and r2.note.withdrawn_at is None
        assert (await note_svc.read_note(alice.employee_id, note_id=r2.note.note_id)).raw_text == "同正文"

    e1 = await note_svc.create_note(alice.employee_id, relative_path="rec/exp.md", description="显式", content="显式正文", idempotency_key="mysql-rw1-exp")
    e2 = await note_svc.create_note(alice.employee_id, relative_path="rec/exp.md", description="显式", content="显式正文", idempotency_key="mysql-rw1-exp")
    assert e2.deduplicated is True and e2.note.note_id == e1.note.note_id


@pytest.mark.asyncio
async def test_rework1_mysql_4_search_notes_pagination_across_batches(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
) -> None:
    """真实 MySQL #4：mine(205) 与 company_public(105) 跨批 100 边界命中唯一最旧项与同 updated_at 游标。"""
    svc_bag = _make_services(isolated_mysql, tmp_path)
    alice = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-4a",
        display_name="陈清禾",
        auth_subject="sub-rw1-4a",
        wisp_tree_id="tree-rw1-4a",
    )
    bob = await svc_bag["emp_repo"].create(
        employee_id="emp-rw1-4b",
        display_name="林知夏",
        auth_subject="sub-rw1-4b",
        wisp_tree_id="tree-rw1-4b",
    )
    note_svc: WorkNoteService = svc_bag["note_svc"]
    base_ts = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    mine_ids: list[str] = []
    for i in range(205):
        body = f"m {i}" + (" MYSQL_UNIQUE_MINE_OLDEST" if i == 0 else "")
        n = (await note_svc.create_note(alice.employee_id, relative_path=f"mp/m_{i:03d}.md", description=f"m {i}", content=body, visibility="private")).note
        mine_ids.append(n.note_id)
    async with isolated_mysql.transaction() as cur:
        for i, nid in enumerate(mine_ids):
            ts = base_ts + timedelta(seconds=105) if 102 <= i <= 108 else base_ts + timedelta(seconds=i)
            await cur.execute("UPDATE wisp_work_notes SET updated_at = %s WHERE note_id = %s", (_naive_utc(ts), nid))

    mine_hit = await note_svc.search_notes(alice.employee_id, query="MYSQL_UNIQUE_MINE_OLDEST", scope="mine", limit=1)
    assert len(mine_hit) == 1 and mine_hit[0].note.note_id == mine_ids[0]

    pub_ids: list[str] = []
    for i in range(105):
        body = f"p {i}" + (" MYSQL_UNIQUE_PUB_OLDEST" if i == 0 else "")
        n = (await note_svc.create_note(alice.employee_id, relative_path=f"pp/p_{i:03d}.md", description=f"p {i}", content=body, visibility="shareable")).note
        pub_ids.append(n.note_id)
    async with isolated_mysql.transaction() as cur:
        for i, nid in enumerate(pub_ids):
            ts = base_ts + timedelta(seconds=505) if 2 <= i <= 8 else base_ts + timedelta(seconds=500 + i)
            await cur.execute("UPDATE wisp_work_notes SET updated_at = %s WHERE note_id = %s", (_naive_utc(ts), nid))

    pub_hit = await note_svc.search_notes(bob.employee_id, query="MYSQL_UNIQUE_PUB_OLDEST", scope="company_public", limit=1)
    assert len(pub_hit) == 1 and pub_hit[0].note.note_id == pub_ids[0]


@pytest.mark.asyncio
async def test_rework1_mysql_5_delete_unlink_failure_rollback_and_recreate(
    isolated_mysql: MySQLResource,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """真实 MySQL #5：unlink 故障回滚后重试删除 + 同路径重建 + 旧 ID no_change=True 不误删新文件 + 提交失败恢复原盘。"""
    emp_repo = EmployeeRepository(isolated_mysql)
    alice = await emp_repo.create(
        employee_id="emp-rw1-5",
        display_name="陈清禾",
        auth_subject="sub-rw1-5",
        wisp_tree_id="tree-rw1-5",
    )
    failing_repo = _FailingWithdrawWorkNoteRepo(isolated_mysql)
    note_svc = WorkNoteService(failing_repo, data_dir=tmp_path / "data", policy=WispPolicySettings())
    emp_root = tmp_path / "data" / "work_notes" / alice.employee_id

    n1 = (await note_svc.create_note(alice.employee_id, relative_path="delm/sub/a.md", description="删盘", content="原始A")).note
    path1 = emp_root / "delm" / "sub" / "a.md"
    bytes1 = path1.read_bytes()
    orig_unlink = Path.unlink
    fail_once = True

    def _flaky_unlink(self: Path, missing_ok: bool = False) -> None:
        if fail_once and self == path1:
            raise OSError(errno.EACCES, "denied")
        orig_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", _flaky_unlink)
    with pytest.raises(ServiceError) as exc_d:
        await note_svc.delete_note(alice.employee_id, note_id=n1.note_id, expected_version=n1.version)
    assert exc_d.value.code == "note_file_delete_failed"
    assert path1.read_bytes() == bytes1
    assert await failing_repo.get_for_owner(owner_employee_id=alice.employee_id, note_id=n1.note_id) is not None

    fail_once = False
    assert (await note_svc.delete_note(alice.employee_id, note_id=n1.note_id, expected_version=n1.version)).no_change is False
    assert not path1.exists() and not (emp_root / "delm").exists()

    n2 = (await note_svc.create_note(alice.employee_id, relative_path="delm/sub/a.md", description="重建", content="新内容B")).note
    bytes2 = path1.read_bytes()
    assert (await note_svc.delete_note(alice.employee_id, note_id=n1.note_id, expected_version=n1.version)).no_change is True
    assert path1.read_bytes() == bytes2

    failing_repo.fail_next_withdraw = True
    with pytest.raises(ServiceError) as exc_commit:
        await note_svc.delete_note(alice.employee_id, note_id=n2.note_id, expected_version=n2.version)
    assert exc_commit.value.code == "internal_error"
    assert exc_commit.value.status_code == 500
    assert isinstance(exc_commit.value.__cause__, RuntimeError)
    assert path1.read_bytes() == bytes2
    assert await failing_repo.get_for_owner(owner_employee_id=alice.employee_id, note_id=n2.note_id) is not None


# ---------------------------------------------------------------------------
# 9. T-054 REWORK #2 纯合成离线回归测试（rework2_synthetic，零 .env/MySQL/Redis）
# ---------------------------------------------------------------------------

from app.model import ArtifactRecord, RelayRecord


class _SyntheticArtifactRepository:
    """内存版 ArtifactRepository（实现无 200 截断的全量键集扫描契约，供真实 ArtifactService 调用）。"""

    def __init__(self) -> None:
        self._rows: dict[str, ArtifactRecord] = {}
        self.list_all_calls: list[str] = []
        self.fail_list_error: Exception | None = None

    def add_record(self, record: ArtifactRecord) -> ArtifactRecord:
        self._rows[record.artifact_id] = record
        return record

    async def list_all_sealed_or_sensitive_for_owner(
        self,
        *,
        owner_employee_id: str,
        page_size: int = 200,
    ) -> list[ArtifactRecord]:
        _ = page_size
        self.list_all_calls.append(owner_employee_id)
        if self.fail_list_error is not None:
            raise self.fail_list_error
        items = [
            rec
            for rec in self._rows.values()
            if rec.employee_id == owner_employee_id
            and rec.withdrawn_at is None
            and (rec.sensitivity_level == "sensitive" or rec.visibility == "private")
        ]
        items.sort(key=lambda r: (r.created_at, r.artifact_id))
        return items


def _register_disk_artifact(
    art_repo: _SyntheticArtifactRepository,
    art_svc: ArtifactService,
    *,
    owner_employee_id: str,
    filename: str,
    content_bytes: bytes | None,
    mime_type: str = "text/plain",
    sensitivity_level: str = "unclassified",
    visibility: str = "private",
    created_at: datetime | None = None,
    artifact_id: str | None = None,
) -> ArtifactRecord:
    aid = ensure_uuid_v4(artifact_id, field_name="artifact_id") if artifact_id else new_uuid_v4()
    ext = Path(filename).suffix.lower() or ".bin"
    target = art_svc.artifacts_root / owner_employee_id / f"{aid}{ext}"
    if content_bytes is not None:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content_bytes)
        size_bytes = len(content_bytes)
        sha256_hex = hashlib.sha256(content_bytes).hexdigest()
    else:
        size_bytes = 128
        sha256_hex = "a" * 64
    ts = created_at or datetime(2026, 12, 20, 9, 0, 0, tzinfo=timezone.utc)
    rec = ArtifactRecord(
        artifact_id=aid,
        employee_id=owner_employee_id,
        storage_uri=f"file://{target}",
        filename=filename,
        mime_type=mime_type,
        size_bytes=size_bytes,
        sha256=sha256_hex,
        sensitivity_level=sensitivity_level,  # type: ignore[arg-type]
        visibility=visibility,  # type: ignore[arg-type]
        withdrawn_at=None,
        created_at=ts,
        updated_at=ts,
    )
    return art_repo.add_record(rec)


def _make_real_artifact_note_stack(
    tmp_path: Path,
    *,
    policy: WispPolicySettings | None = None,
) -> tuple[_SyntheticWorkNoteRepository, WorkNoteService, _SyntheticArtifactRepository, ArtifactService]:
    eff_policy = policy or WispPolicySettings(work_note_max_files_per_employee=500)
    data_dir = tmp_path / "data"
    art_repo = _SyntheticArtifactRepository()
    art_svc = ArtifactService(art_repo, data_dir=data_dir, policy=eff_policy)  # type: ignore[arg-type]
    note_repo = _SyntheticWorkNoteRepository(
        employee_profiles={
            "emp-syn-alice": ("陈清禾", "研发", ("Qinghe",)),
            "emp-syn-bob": ("林知夏", "产品", ("Zhixia",)),
        }
    )
    note_svc = WorkNoteService(
        note_repo,  # type: ignore[arg-type]
        data_dir=data_dir,
        policy=eff_policy,
        artifact_service=art_svc,
    )
    return note_repo, note_svc, art_repo, art_svc


def _seed_raw_note_record(
    repo: _SyntheticWorkNoteRepository,
    *,
    owner_employee_id: str,
    relative_path: str,
    raw_bytes: bytes,
    title: str = "种子笔记",
    description: str = "种子摘要",
    visibility: str = "shareable",
    tags: tuple[str, ...] = ("测试",),
) -> WorkNoteRecord:
    nid = new_uuid_v4()
    text = raw_bytes.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
    line_count = 0 if text == "" else len(text.split("\n"))
    ts = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
    rec = WorkNoteRecord(
        note_id=nid,
        employee_id=owner_employee_id,
        source_task_id=None,
        source_message_id=None,
        idempotency_key=f"seed:{nid}",
        category="fact",
        relative_path=relative_path,
        title=title,
        description=description,
        sha256=hashlib.sha256(raw_bytes).hexdigest(),
        size_bytes=len(raw_bytes),
        line_count=line_count,
        tags=tags,
        visibility=visibility,  # type: ignore[arg-type]
        supersedes_note_id=None,
        withdrawn_at=None,
        version=1,
        created_at=ts,
        updated_at=ts,
    )
    repo._rows[nid] = rec
    return rec


@pytest.mark.asyncio
async def test_rework2_synthetic_1_hydrate_note_content_clears_all_failure_branches(
    tmp_path: Path,
) -> None:
    """REWORK #2 - #1：hydrate_note_content 在全部 6 个失败分支下均将已有非空 content 清空为 ""。"""
    repo, note_svc, _art_repo, _art_svc = _make_real_artifact_note_stack(tmp_path)
    alice = "emp-syn-alice"
    created = (
        await note_svc.create_note(
            alice,
            relative_path="hyd/check.md",
            description="校验清空正文",
            content="原始安全正文",
        )
    ).note
    base_rec = repo.raw_record(created.note_id)
    assert base_rec is not None
    prefilled = replace(base_rec, content="SHOULD_BE_CLEARED")
    assert note_svc.hydrate_note_content(prefilled).content == "原始安全正文"

    disk_path = tmp_path / "data" / "work_notes" / alice / "hyd" / "check.md"
    orig_bytes = disk_path.read_bytes()

    # 1) notes_root=None
    note_svc_no_root = WorkNoteService(repo, data_dir=None, policy=WispPolicySettings())  # type: ignore[arg-type]
    assert note_svc_no_root.notes_root is None
    assert note_svc_no_root.hydrate_note_content(prefilled).content == ""

    # 2) withdrawn_at != None
    assert note_svc.hydrate_note_content(
        replace(prefilled, withdrawn_at=datetime.now(timezone.utc))
    ).content == ""

    # 3) 空 relative_path
    assert note_svc.hydrate_note_content(replace(prefilled, relative_path="")).content == ""

    # 4) 文件缺失
    disk_path.unlink()
    assert note_svc.hydrate_note_content(prefilled).content == ""

    # 5) symlink（指向同字节外部文件，确保仅因软链拦截）
    outside_file = tmp_path / "outside_hydrate_target.md"
    outside_file.write_bytes(orig_bytes)
    disk_path.symlink_to(outside_file)
    assert note_svc.hydrate_note_content(prefilled).content == ""

    # 6) 磁盘篡改哈希失配（等长及不等长）
    disk_path.unlink()
    tampered_same_len = b"X" * len(orig_bytes)
    assert len(tampered_same_len) == len(orig_bytes)
    disk_path.write_bytes(tampered_same_len)
    assert note_svc.hydrate_note_content(prefilled).content == ""

    disk_path.write_bytes(b"TAMPERED_LONGER_CONTENT\nSECOND_LINE")
    assert note_svc.hydrate_note_content(prefilled).content == ""


@pytest.mark.asyncio
async def test_rework2_synthetic_2_work_note_sealed_guard_full_scan_and_fail_closed(
    tmp_path: Path,
) -> None:
    """REWORK #2 - #2：全量分页+流式防泄守卫拦截 111 行/超 64KiB/超 200 件/二进制 ID/缺失原件 fail-closed 且不误伤正常笔记。"""
    note_repo, note_svc, art_repo, art_svc = _make_real_artifact_note_stack(tmp_path)
    alice = "emp-syn-alice"
    emp_root = tmp_path / "data" / "work_notes" / alice
    base_ts = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    # 构造 4 类隐藏/敏感原件：
    # (a) 110 行普通材料 + 第 111 行独有完整中文末行
    line_111_secret = "第百十一独有保密条款银杏矩阵终审口令"
    body_110 = "\n".join(f"历史常规台账记录条目序号{i:03d}留存备查" for i in range(1, 111))
    _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="ledger_111.txt",
        content_bytes=f"{body_110}\n{line_111_secret}".encode("utf-8"),
        visibility="private",
        created_at=base_ts + timedelta(seconds=10),
    )

    # (b) >64 KiB 尾段敏感文本
    tail_64k_secret = "尾段绝密预算代号青铜星轨七号"
    filler_over_64k = "常规历史归档填充文本行用于越过六十四千字节边界留存\n" * 1600
    assert len(filler_over_64k.encode("utf-8")) > 65536
    _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="big_tail.md",
        content_bytes=f"{filler_over_64k}{tail_64k_secret}".encode("utf-8"),
        visibility="private",
        created_at=base_ts + timedelta(seconds=20),
    )

    # (c) >200 件原件：最旧第 1 件为私密敏感文本，后接 205 件其他私密原件
    oldest_200_secret = "第零一号远古秘钥琥珀灯塔方案"
    _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="oldest_001.txt",
        content_bytes=oldest_200_secret.encode("utf-8"),
        sensitivity_level="sensitive",
        visibility="shareable",
        created_at=base_ts,
    )
    for idx in range(1, 206):
        _register_disk_artifact(
            art_repo,
            art_svc,
            owner_employee_id=alice,
            filename=f"filler_{idx:03d}.txt",
            content_bytes=f"常规私密归档占位记录编号{idx:04d}仅作数量越界测试".encode("utf-8"),
            visibility="private",
            created_at=base_ts + timedelta(seconds=100 + idx),
        )

    # (d) 非文本二进制 private 原件（标准 UUID 与紧凑十六进制）
    bin_rec = _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="vault_blob.bin",
        content_bytes=b"\x00\x01\x02BINARY_SECRET\xff",
        mime_type="application/octet-stream",
        visibility="private",
        created_at=base_ts + timedelta(seconds=30),
    )
    bin_id_std = bin_rec.artifact_id
    bin_id_compact = bin_id_std.replace("-", "")
    assert len(await art_repo.list_all_sealed_or_sensitive_for_owner(owner_employee_id=alice)) == 209

    # 预先准备一份正常公开笔记与多份待转公开私密笔记
    clean_pub = (
        await note_svc.create_note(
            alice,
            relative_path="guard/clean.md",
            title="周例会排期纪要",
            description="记录周例会排期与联调节点",
            content="季度排期复核，周三对齐方案与测试范围，周五完成联调验收。",
            tags=("排期", "例会"),
            visibility="shareable",
        )
    ).note
    clean_pub_path = emp_root / "guard" / "clean.md"

    leak_tokens = (
        ("line111", line_111_secret),
        ("tail64k", tail_64k_secret),
        ("oldest200", oldest_200_secret),
        ("bin_std", bin_id_std),
        ("bin_compact", bin_id_compact.upper()),
    )

    for label, token in leak_tokens:
        # 1) create_note(shareable)
        create_rel = f"guard/deny_create_{label}.md"
        with pytest.raises(BusinessPolicyError) as exc_c:
            await note_svc.create_note(
                alice,
                relative_path=create_rel,
                title="正常标题",
                description="正常摘要",
                content=f"夹带特征：{token}",
                visibility="shareable",
            )
        assert exc_c.value.code == "sealed_artifact_forbidden", label
        assert not (emp_root / create_rel).exists()
        assert await note_repo.get_by_path_for_owner(
            owner_employee_id=alice,
            relative_path=create_rel,
            include_withdrawn=True,
        ) is None

        # 2) edit_note（正文编辑与 update_meta 改 title/description/tags）
        snap_bytes = clean_pub_path.read_bytes()
        snap_rec = note_repo.raw_record(clean_pub.note_id)
        with pytest.raises(BusinessPolicyError) as exc_eb:
            await note_svc.edit_note(
                alice,
                note_id=clean_pub.note_id,
                expected_version=clean_pub.version,
                mode="replace_snippet",
                old_text="联调验收",
                new_text=f"联调验收 {token}",
            )
        assert exc_eb.value.code == "sealed_artifact_forbidden", label
        assert clean_pub_path.read_bytes() == snap_bytes
        assert note_repo.raw_record(clean_pub.note_id) == snap_rec

        for meta_kwargs in (
            {"title": f"标题 {token}"},
            {"description": f"摘要 {token}"},
            {"tags": (f"标签{token}",)},
        ):
            with pytest.raises(BusinessPolicyError) as exc_em:
                await note_svc.edit_note(
                    alice,
                    note_id=clean_pub.note_id,
                    expected_version=clean_pub.version,
                    mode="update_meta",
                    **meta_kwargs,
                )
            assert exc_em.value.code == "sealed_artifact_forbidden", (label, meta_kwargs)
            assert clean_pub_path.read_bytes() == snap_bytes
            assert note_repo.raw_record(clean_pub.note_id) == snap_rec

        # 3) update_visibility(shareable)：私密笔记允许创建，转公开必须拦截且盘库不变
        priv_note = (
            await note_svc.create_note(
                alice,
                relative_path=f"guard/priv_{label}.md",
                title="私密草稿",
                description="私密摘要",
                content=f"内部引用：{token}",
                visibility="private",
            )
        ).note
        priv_path = emp_root / f"guard/priv_{label}.md"
        priv_snap_bytes = priv_path.read_bytes()
        priv_snap_rec = note_repo.raw_record(priv_note.note_id)
        with pytest.raises(BusinessPolicyError) as exc_uv:
            await note_svc.update_visibility(
                alice,
                note_id=priv_note.note_id,
                expected_version=priv_note.version,
                visibility="shareable",
            )
        assert exc_uv.value.code == "sealed_artifact_forbidden", label
        assert priv_path.read_bytes() == priv_snap_bytes
        assert note_repo.raw_record(priv_note.note_id) == priv_snap_rec

        # 4) correct_note(shareable)
        with pytest.raises(BusinessPolicyError) as exc_cor:
            await note_svc.correct_note(
                alice,
                target_note_id=clean_pub.note_id,
                expected_version=clean_pub.version,
                corrected_content=f"纠偏内容：{token}",
                visibility="shareable",
            )
        assert exc_cor.value.code == "sealed_artifact_forbidden", label
        assert clean_pub_path.read_bytes() == snap_bytes
        assert note_repo.raw_record(clean_pub.note_id) == snap_rec

    # 5) 正常无关 shareable 笔记全入口顺利通过不受误伤
    ok_note = (
        await note_svc.create_note(
            alice,
            relative_path="guard/ok_priv_then_pub.md",
            title="需求评审结论",
            description="对齐核心模块排期与验收标准",
            content="周四完成需求评审，明确下周迭代范围与交付节奏。",
            tags=("评审",),
            visibility="private",
        )
    ).note
    ok_note = await note_svc.update_visibility(
        alice,
        note_id=ok_note.note_id,
        expected_version=ok_note.version,
        visibility="shareable",
    )
    assert ok_note.visibility == "shareable"
    ok_note = await note_svc.edit_note(
        alice,
        note_id=ok_note.note_id,
        expected_version=ok_note.version,
        mode="replace_snippet",
        old_text="交付节奏",
        new_text="交付安排",
    )
    ok_note = await note_svc.edit_note(
        alice,
        note_id=ok_note.note_id,
        expected_version=ok_note.version,
        mode="update_meta",
        title="需求评审定稿",
        description="确认核心模块排期与联调节点",
        tags=("评审", "定稿"),
    )
    ok_cor = await note_svc.correct_note(
        alice,
        target_note_id=ok_note.note_id,
        expected_version=ok_note.version,
        corrected_content="周四完成需求评审定稿，明确周五前输出验收清单。",
        visibility="shareable",
    )
    assert ok_cor.new_note.visibility == "shareable"
    assert "验收清单" in ok_cor.new_note.content

    # 6) 盘上缺失不可核验的隐藏/敏感文本原件（fail-closed）
    _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="missing_secret.txt",
        content_bytes=None,
        visibility="private",
        created_at=base_ts + timedelta(seconds=500),
    )
    clean_snap_bytes = (emp_root / ok_cor.new_note.relative_path).read_bytes()
    clean_snap_rec = note_repo.raw_record(ok_cor.new_note.note_id)
    ok_priv = (
        await note_svc.create_note(
            alice,
            relative_path="guard/clean_priv_fail_closed.md",
            title="正常私密",
            description="正常私密摘要",
            content="完全无关的正常私密内容",
            visibility="private",
        )
    ).note
    ok_priv_path = emp_root / ok_priv.relative_path
    ok_priv_bytes = ok_priv_path.read_bytes()
    ok_priv_rec = note_repo.raw_record(ok_priv.note_id)

    with pytest.raises(BusinessPolicyError) as exc_fc_create:
        await note_svc.create_note(
            alice,
            relative_path="guard/fc_create.md",
            title="正常公开",
            description="正常公开摘要",
            content="完全无关的正常公开内容",
            visibility="shareable",
        )
    assert exc_fc_create.value.code == "sealed_artifact_forbidden"
    assert not (emp_root / "guard/fc_create.md").exists()

    with pytest.raises(BusinessPolicyError) as exc_fc_edit:
        await note_svc.edit_note(
            alice,
            note_id=ok_cor.new_note.note_id,
            expected_version=ok_cor.new_note.version,
            mode="update_meta",
            description="无敏感词摘要变更",
        )
    assert exc_fc_edit.value.code == "sealed_artifact_forbidden"
    assert (emp_root / ok_cor.new_note.relative_path).read_bytes() == clean_snap_bytes
    assert note_repo.raw_record(ok_cor.new_note.note_id) == clean_snap_rec

    with pytest.raises(BusinessPolicyError) as exc_fc_vis:
        await note_svc.update_visibility(
            alice,
            note_id=ok_priv.note_id,
            expected_version=ok_priv.version,
            visibility="shareable",
        )
    assert exc_fc_vis.value.code == "sealed_artifact_forbidden"
    assert ok_priv_path.read_bytes() == ok_priv_bytes
    assert note_repo.raw_record(ok_priv.note_id) == ok_priv_rec

    with pytest.raises(BusinessPolicyError) as exc_fc_cor:
        await note_svc.correct_note(
            alice,
            target_note_id=ok_cor.new_note.note_id,
            expected_version=ok_cor.new_note.version,
            corrected_content="无敏感词纠偏正文",
            visibility="shareable",
        )
    assert exc_fc_cor.value.code == "sealed_artifact_forbidden"
    assert (emp_root / ok_cor.new_note.relative_path).read_bytes() == clean_snap_bytes
    assert note_repo.raw_record(ok_cor.new_note.note_id) == clean_snap_rec

    # 查询仓储异常同样 fail-closed
    art_repo.fail_list_error = RuntimeError("synthetic_repo_down")
    with pytest.raises(BusinessPolicyError) as exc_fc_repo:
        await note_svc.create_note(
            alice,
            relative_path="guard/fc_repo.md",
            title="正常标题",
            description="正常摘要",
            content="完全无关正文",
            visibility="shareable",
        )
    assert exc_fc_repo.value.code == "sealed_artifact_forbidden"


@pytest.mark.asyncio
async def test_rework2_synthetic_3_notes_root_symlink_and_pre_strip_control_chars(
    tmp_path: Path,
) -> None:
    """REWORK #2 - #3：work_notes 本级 symlink（初始化前/后）全拒且 delete 仅写墓碑；strip 前拒控制字符而放行普通空格。"""
    alice = "emp-syn-alice"
    outside_root = tmp_path / "outside_work_notes_root"
    outside_emp = outside_root / alice
    outside_emp.mkdir(parents=True)
    sentinel_bytes = b"OUTSIDE_WORK_NOTES_SENTINEL"
    outside_file = outside_emp / "escape.md"
    outside_file.write_bytes(sentinel_bytes)

    # ① DATA_DIR/work_notes 在 WorkNoteService.__init__ 前即已是符号链接
    data_pre = tmp_path / "data_pre"
    data_pre.mkdir()
    pre_link = data_pre / "work_notes"
    pre_link.symlink_to(outside_root)

    repo_pre, note_svc_pre, _art_repo_pre, _art_svc_pre = _make_real_artifact_note_stack(
        tmp_path,
        policy=WispPolicySettings(work_note_max_files_per_employee=50),
    )
    note_svc_pre = WorkNoteService(repo_pre, data_dir=data_pre, policy=WispPolicySettings())  # type: ignore[arg-type]
    pre_rec = _seed_raw_note_record(
        repo_pre,
        owner_employee_id=alice,
        relative_path="escape.md",
        raw_bytes=sentinel_bytes,
        title="SENTINEL_NEEDLE",
        description="外链测试",
        visibility="shareable",
    )
    cutoff = pre_rec.updated_at + timedelta(minutes=5)

    for label, coro in (
        ("pre_create", note_svc_pre.create_note(alice, relative_path="new.md", description="写", content="正文")),
        ("pre_read", note_svc_pre.read_note(alice, note_id=pre_rec.note_id)),
        (
            "pre_edit_body",
            note_svc_pre.edit_note(
                alice,
                note_id=pre_rec.note_id,
                expected_version=pre_rec.version,
                mode="replace_snippet",
                old_text="SENTINEL",
                new_text="REPL",
            ),
        ),
        (
            "pre_edit_meta",
            note_svc_pre.edit_note(
                alice,
                note_id=pre_rec.note_id,
                expected_version=pre_rec.version,
                mode="update_meta",
                description="新摘要",
            ),
        ),
        (
            "pre_move",
            note_svc_pre.move_note(
                alice,
                note_id=pre_rec.note_id,
                expected_version=pre_rec.version,
                new_relative_path="moved.md",
            ),
        ),
        (
            "pre_correct",
            note_svc_pre.correct_note(
                alice,
                target_note_id=pre_rec.note_id,
                expected_version=pre_rec.version,
                corrected_content="新正文",
            ),
        ),
        (
            "pre_frozen_read",
            note_svc_pre.inspect_note_for_background(alice, note_id=pre_rec.note_id, cutoff_at=cutoff),
        ),
    ):
        with pytest.raises(InvalidInputError) as exc_pre:
            await coro
        assert exc_pre.value.code == "invalid_note_path", label

    assert await note_svc_pre.search_notes(alice, query="SENTINEL", scope="mine") == []
    assert await note_svc_pre.search_notes(alice, query="SENTINEL_NEEDLE", scope="company_public") == []
    assert note_svc_pre.hydrate_note_content(replace(pre_rec, content="SHOULD_BE_CLEARED")).content == ""

    pre_del = await note_svc_pre.delete_note(alice, note_id=pre_rec.note_id, expected_version=pre_rec.version)
    assert pre_del.no_change is False
    assert repo_pre.raw_record(pre_rec.note_id).withdrawn_at is not None  # type: ignore[union-attr]
    assert pre_link.is_symlink()
    assert outside_file.read_bytes() == sentinel_bytes

    # ② DATA_DIR/work_notes 在初始化后被替换为符号链接
    data_post = tmp_path / "data_post"
    repo_post = _SyntheticWorkNoteRepository(
        employee_profiles={alice: ("陈清禾", "研发", ("Qinghe",))}
    )
    note_svc_post = WorkNoteService(repo_post, data_dir=data_post, policy=WispPolicySettings())  # type: ignore[arg-type]
    post_rec = (
        await note_svc_post.create_note(
            alice,
            relative_path="escape.md",
            title="POST_SENTINEL",
            description="后替换测试",
            content=sentinel_bytes.decode("utf-8"),
            visibility="shareable",
        )
    ).note
    real_root = data_post / "work_notes"
    real_root.rename(tmp_path / "moved_real_work_notes")
    real_root.symlink_to(outside_root)

    for label, coro in (
        ("post_create", note_svc_post.create_note(alice, relative_path="new2.md", description="写", content="正文")),
        ("post_read", note_svc_post.read_note(alice, note_id=post_rec.note_id)),
        (
            "post_edit_body",
            note_svc_post.edit_note(
                alice,
                note_id=post_rec.note_id,
                expected_version=post_rec.version,
                mode="replace_snippet",
                old_text="SENTINEL",
                new_text="REPL",
            ),
        ),
        (
            "post_edit_meta",
            note_svc_post.edit_note(
                alice,
                note_id=post_rec.note_id,
                expected_version=post_rec.version,
                mode="update_meta",
                description="新摘要2",
            ),
        ),
        (
            "post_move",
            note_svc_post.move_note(
                alice,
                note_id=post_rec.note_id,
                expected_version=post_rec.version,
                new_relative_path="moved2.md",
            ),
        ),
        (
            "post_correct",
            note_svc_post.correct_note(
                alice,
                target_note_id=post_rec.note_id,
                expected_version=post_rec.version,
                corrected_content="新正文2",
            ),
        ),
        (
            "post_frozen_read",
            note_svc_post.inspect_note_for_background(alice, note_id=post_rec.note_id, cutoff_at=cutoff),
        ),
    ):
        with pytest.raises(InvalidInputError) as exc_post:
            await coro
        assert exc_post.value.code == "invalid_note_path", label

    assert await note_svc_post.search_notes(alice, query="SENTINEL", scope="mine") == []
    assert await note_svc_post.search_notes(alice, query="POST_SENTINEL", scope="company_public") == []

    post_del = await note_svc_post.delete_note(alice, note_id=post_rec.note_id, expected_version=post_rec.version)
    assert post_del.no_change is False
    assert repo_post.raw_record(post_rec.note_id).withdrawn_at is not None  # type: ignore[union-attr]
    assert real_root.is_symlink()
    assert outside_file.read_bytes() == sentinel_bytes

    # ③ strip() 前控制字符拒绝（前导 / 尾随 / 内嵌）+ 正常首尾普通空格仍可用
    ctrl_chars = ("\n", "\r", "\t", "\x00", "\x1f", "\x7f")
    for ch in ctrl_chars:
        for raw_rel in (f"{ch}docs/ok.md", f"docs/ok.md{ch}", f"docs/o{ch}k.md"):
            with pytest.raises(InvalidInputError) as exc_rp:
                normalize_relative_path(raw_rel)
            assert exc_rp.value.code == "invalid_note_path", repr(raw_rel)

        for raw_pref in (f"{ch}docs/sub", f"docs/sub{ch}", f"docs/s{ch}ub"):
            with pytest.raises(InvalidInputError) as exc_dp:
                normalize_dir_prefix(raw_pref)
            assert exc_dp.value.code == "invalid_dir_prefix", repr(raw_pref)

        for raw_emp in (f"{ch}emp-ok", f"emp-ok{ch}", f"emp{ch}ok"):
            with pytest.raises(InvalidInputError) as exc_ei:
                work_note_service_module._validate_employee_id(raw_emp)
            assert exc_ei.value.code == "invalid_owner_path", repr(raw_emp)

    assert normalize_relative_path("  docs/ok.md  ") == "docs/ok.md"
    assert normalize_dir_prefix("  docs/sub  ") == "docs/sub/"
    assert work_note_service_module._validate_employee_id("  emp-syn-ok  ") == "emp-syn-ok"

    repo_sp, note_svc_sp, _ar_sp, _as_sp = _make_real_artifact_note_stack(tmp_path / "space_case")
    created_sp = (
        await note_svc_sp.create_note(
            alice,
            relative_path="  docs/ok.md  ",
            description="普通空格修剪",
            content="正常正文",
        )
    ).note
    assert created_sp.relative_path == "docs/ok.md"
    assert (await note_svc_sp.read_note(alice, note_id=created_sp.note_id)).raw_text == "正常正文"
    assert repo_sp.raw_record(created_sp.note_id) is not None


@pytest.mark.asyncio
async def test_rework2_synthetic_4_peek_employee_work_notes_bounded_redaction(
    tmp_path: Path,
) -> None:
    """REWORK #2 - #4：peek_employee_work_notes 有界脱敏摘录、内部原文防抄、时间语义不变与 fail-closed。"""
    note_repo, note_svc, art_repo, art_svc = _make_real_artifact_note_stack(tmp_path)
    alice = "emp-syn-alice"
    bob = "emp-syn-bob"
    cutoff = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)

    # 隐藏/敏感原件（111 行独有中文、跨行原文、非文本二进制 ID）
    line_111_secret = "第百十一绝密核查口令翡翠苍穹终端"
    cross_line_full = "跨行绝密前段六字后段八字壬癸子丑"
    cross_part_a, cross_part_b = "跨行绝密前段六字", "后段八字壬癸子丑"
    assert cross_part_a + cross_part_b == cross_line_full

    body_110 = "\n".join(f"历史归档背景行序号{i:03d}无关占位" for i in range(1, 111))
    _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="tracer_secret.txt",
        content_bytes=f"{body_110}\n{line_111_secret}\n{cross_line_full}".encode("utf-8"),
        visibility="private",
        created_at=cutoff - timedelta(hours=3),
    )
    bin_rec = _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="tracer_blob.bin",
        content_bytes=b"\x10\x20\x30BIN",
        mime_type="application/octet-stream",
        visibility="private",
        created_at=cutoff - timedelta(hours=2),
    )
    sealed_std = bin_rec.artifact_id
    sealed_compact = sealed_std.replace("-", "")
    extra_uuid = new_uuid_v4()
    internal_aep = "aep_secret9876"
    internal_tree = "tree-internal-99"
    internal_sub = "sub-internal-88"
    tail_secret_a = "超四百字尾段绝密词琥珀星盘"
    tail_benign_c = "矿工防抄尾段独有语义校验词松柏青灯"

    # 笔记 A：含标准/紧凑 sealed ID、111 行秘密、内部标识及超 400 字尾段
    note_a = (
        await note_svc.create_note(
            alice,
            relative_path=f"miner/{sealed_std}_{sealed_compact}/a.md",
            title=f"标题含 {sealed_std} {sealed_compact} {line_111_secret} {extra_uuid} {internal_aep}",
            description=f"摘要含 {internal_tree} {internal_sub} {line_111_secret} {sealed_compact}",
            content=(
                f"首行含 {sealed_std} 与 {sealed_compact} 与 {extra_uuid}\n"
                f"二行含 {internal_aep} 与 {internal_tree} 与 {internal_sub}\n"
                f"三行含 {line_111_secret}\n"
                + ("安全背景填充字符" * 60)
                + f"\n{tail_secret_a}"
            ),
            tags=(f"tag-{sealed_std}", f"tag-{internal_aep}", line_111_secret),
            visibility="private",
        )
    ).note
    note_repo.set_timestamps(
        note_a.note_id,
        created_at=cutoff - timedelta(minutes=30),
        updated_at=cutoff - timedelta(minutes=20),
    )

    # 笔记 B：跨行拆分的原件片段（正常路径不受遮盖）
    note_b = (
        await note_svc.create_note(
            alice,
            relative_path="miner/normal_dir/cross.md",
            title="跨行核对记录",
            description="跨行测试摘要",
            content=f"{cross_part_a}\n{cross_part_b}\n" + ("跨行背景填充" * 80),
            tags=("正常标签",),
            visibility="private",
        )
    ).note
    note_repo.set_timestamps(
        note_b.note_id,
        created_at=cutoff - timedelta(minutes=25),
        updated_at=cutoff - timedelta(minutes=15),
    )

    # 笔记 C：created_at <= cutoff < updated_at，且尾段 >400 字（用于验证时间语义不变 + 内部原文防抄）
    note_c = (
        await note_svc.create_note(
            alice,
            relative_path="miner/normal_dir/after_cutoff.md",
            title="排期跟进",
            description="记录阶段性对齐结论",
            content=("一般进度说明文字" * 60) + f"\n{tail_benign_c}",
            tags=("排期",),
            visibility="private",
        )
    ).note
    note_repo.set_timestamps(
        note_c.note_id,
        created_at=cutoff - timedelta(minutes=10),
        updated_at=cutoff + timedelta(minutes=10),
    )

    r1 = RelayRecord(
        relay_id=new_uuid_v4(),
        correlation_id=new_uuid_v4(),
        parent_relay_id=None,
        from_employee_id=alice,
        to_employee_id=bob,
        intent="notify",
        hop_count=1,
        no_reply_needed=True,
        status="closed",
        summary="节点一",
        expected_items=(),
        reply_summary=None,
        cited_note_ids=(),
        owner_notified_at=None,
        voice_reminded_at=None,
        version=1,
        created_at=cutoff - timedelta(minutes=40),
        updated_at=cutoff - timedelta(minutes=40),
    )
    r2 = RelayRecord(
        relay_id=new_uuid_v4(),
        correlation_id=r1.correlation_id,
        parent_relay_id=r1.relay_id,
        from_employee_id=bob,
        to_employee_id=alice,
        intent="notify",
        hop_count=1,
        no_reply_needed=True,
        status="closed",
        summary="节点二",
        expected_items=(),
        reply_summary=None,
        cited_note_ids=(),
        owner_notified_at=None,
        voice_reminded_at=None,
        version=1,
        created_at=cutoff - timedelta(minutes=5),
        updated_at=cutoff - timedelta(minutes=5),
    )

    decision = TraceDecision()
    tracer_tools = _tool_map(
        build_relay_tracer_tools(
            mode="new_event",
            cutoff_at=cutoff,
            default_since=cutoff - timedelta(hours=1),
            default_lookahead_hours=2,
            allowed_frozen_relay_ids={r1.relay_id, r2.relay_id},
            max_trace_nodes=10,
            max_trace_depth=3,
            relay_repo=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            work_note_service=note_svc,
            event_service=_SyntheticUnusedDep(),  # type: ignore[arg-type]
            decision=decision,
            seed_relays=(r1, r2),
            artifact_service=art_svc,
        )
    )

    peek_res = await _call_tool(tracer_tools["peek_employee_work_notes"], employee_id=alice)
    assert peek_res.result.status == "succeeded"
    assert note_repo.list_bg_calls[-1]["max_updated_at"] is None
    notes_out = peek_res.result.tool_result["notes"]
    by_id = {item["note_id"]: item for item in notes_out}
    assert set(by_id) == {note_a.note_id, note_b.note_id, note_c.note_id}

    payload_dump = json.dumps(notes_out, ensure_ascii=False)
    feedback_text = peek_res.result.content.text
    for secret in (
        sealed_std,
        sealed_compact,
        line_111_secret,
        cross_part_a,
        cross_part_b,
        extra_uuid,
        internal_aep,
        internal_tree,
        internal_sub,
        tail_secret_a,
        tail_benign_c,
    ):
        assert secret not in payload_dump, f"tool_result leaked {secret}"
        assert secret not in feedback_text, f"feedback leaked {secret}"

    for item in notes_out:
        assert len(item["content"]) <= 400
    assert by_id[note_a.note_id]["relative_path"] == "miner/[已脱敏编号]_[已脱敏编号]/a.md"
    assert by_id[note_b.note_id]["relative_path"] == "miner/normal_dir/cross.md"
    assert by_id[note_b.note_id]["content"] == "[已脱敏：包含隐藏或敏感原件片段]"
    assert by_id[note_c.note_id]["relative_path"] == "miner/normal_dir/after_cutoff.md"

    # 内部 peeked_notes_by_id 仍保留完整未脱敏原文：抄写超 400 字尾段作为 reason 必须拦截
    bad_submit = await _call_tool(
        tracer_tools["submit_trace_result"],
        matched_relay_ids=[r1.relay_id, r2.relay_id],
        edge_attachments=[
            {
                "child_relay_id": r2.relay_id,
                "parent_relay_ids": [r1.relay_id],
                "edge_type": "continue",
                "reason": f"关联说明：{tail_benign_c}",
            }
        ],
        title="正常事件标题",
        summary="正常事件摘要",
    )
    assert bad_submit.result.status == "failed"
    assert "工作笔记原文" in bad_submit.result.tool_result["reason"]

    ok_submit = await _call_tool(
        tracer_tools["submit_trace_result"],
        matched_relay_ids=[r1.relay_id, r2.relay_id],
        edge_attachments=[
            {
                "child_relay_id": r2.relay_id,
                "parent_relay_ids": [r1.relay_id],
                "edge_type": "continue",
                "reason": "双方完成阶段性排期对齐。",
            }
        ],
        title="排期对齐协同",
        summary="双方确认下一阶段排期节点。",
    )
    assert ok_submit.result.status == "succeeded"

    # 受限原件盘上缺失无法核验时 peek_employee_work_notes fail-closed
    _register_disk_artifact(
        art_repo,
        art_svc,
        owner_employee_id=alice,
        filename="missing_for_peek.txt",
        content_bytes=None,
        visibility="private",
        created_at=cutoff - timedelta(minutes=1),
    )
    peek_fc = await _call_tool(tracer_tools["peek_employee_work_notes"], employee_id=alice)
    assert peek_fc.result.status == "succeeded"
    fc_notes = peek_fc.result.tool_result["notes"]
    assert {it["note_id"] for it in fc_notes} == {note_a.note_id, note_b.note_id, note_c.note_id}
    for it in fc_notes:
        assert it["title"] == "[已脱敏：存在无法核验的受限原件]"
        assert it["description"] == "[已脱敏：存在无法核验的受限原件]"
        assert it["content"] == "[已脱敏：存在无法核验的受限原件]"
        assert it["tags"] == ["[已脱敏：存在无法核验的受限原件]"]
    assert "排期跟进" not in peek_fc.result.content.text
    assert "记录阶段性对齐结论" not in peek_fc.result.content.text
