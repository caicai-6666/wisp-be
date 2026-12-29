"""MySQL 8.4 异步连接池与 agent-core MySQLStorage 同库校验封装。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncmy
from agent_core import MySQLStorage, schema_sql

from app.config.database import MySQLSettings

EXPECTED_AGENT_CORE_TABLES: frozenset[str] = frozenset(
    {
        "agent_core_schema",
        "file_notes",
        "memory",
        "records",
        "spaces",
    }
)
EXPECTED_WISP_TABLES: frozenset[str] = frozenset(
    {
        "wisp_employees",
        "wisp_artifacts",
        "wisp_work_notes",
        "wisp_relays",
        "wisp_guidance_notes",
        "wisp_employee_pins",
        "wisp_events",
        "wisp_event_items",
        "wisp_event_edges",
        "wisp_external_references",
        "wisp_chat_turn_citations",
    }
)
EXPECTED_ALL_TABLES: frozenset[str] = EXPECTED_AGENT_CORE_TABLES | EXPECTED_WISP_TABLES

# 声明式 11 张业务表基线 DDL（与 wisp-deploy/mysql/init/002-wisp-schema.sql 及 wisp-mysql-schema.md 逐字及索引序一致）。
# 注意：仅作独立契约核对，MySQLResource.start() 不执行自动建表或自动迁移。
WISP_SCHEMA_DDL_STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS wisp_employees (
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    display_name VARCHAR(128) NOT NULL,
    aliases_json JSON NOT NULL,
    department VARCHAR(128) NOT NULL DEFAULT '',
    title VARCHAR(128) NOT NULL DEFAULT '',
    auth_subject VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
    wisp_tree_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    voice_dnd TINYINT(1) NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (employee_id),
    UNIQUE KEY uk_wisp_employees_auth_subject (auth_subject),
    UNIQUE KEY uk_wisp_employees_wisp_tree_id (wisp_tree_id),
    KEY idx_wisp_employees_lookup (status, department, display_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_artifacts (
    artifact_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    storage_uri VARCHAR(512) NOT NULL,
    filename VARCHAR(255) NOT NULL,
    mime_type VARCHAR(128) NOT NULL,
    size_bytes BIGINT UNSIGNED NOT NULL,
    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL,
    sensitivity_level VARCHAR(32) NOT NULL DEFAULT 'unclassified',
    visibility VARCHAR(16) NOT NULL DEFAULT 'private',
    render_status VARCHAR(24) NOT NULL DEFAULT 'skipped',
    rendered_storage_uri VARCHAR(512) NULL,
    rendered_mime_type VARCHAR(128) NULL,
    rendered_size_bytes BIGINT UNSIGNED NULL,
    rendered_sha256 CHAR(64) COLLATE utf8mb4_bin NULL,
    rendered_page_count INT UNSIGNED NULL,
    render_workflow_id VARCHAR(128) COLLATE utf8mb4_bin NULL,
    render_gap_id VARCHAR(64) COLLATE utf8mb4_bin NULL,
    render_error_code VARCHAR(64) COLLATE utf8mb4_bin NULL,
    rendered_at DATETIME(6) NULL,
    withdrawn_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (artifact_id),
    KEY idx_wisp_artifacts_owner_time (employee_id, withdrawn_at, created_at),
    KEY idx_wisp_artifacts_owner_sha (employee_id, sha256),
    KEY idx_wisp_artifacts_public (visibility, withdrawn_at, employee_id, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_work_notes (
    note_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    source_task_id VARCHAR(64) COLLATE utf8mb4_bin NULL,
    source_message_id VARCHAR(128) COLLATE utf8mb4_bin NULL,
    idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    category VARCHAR(64) NOT NULL,
    relative_path VARCHAR(512) NOT NULL,
    active_path VARCHAR(512) GENERATED ALWAYS AS (IF(withdrawn_at IS NULL, relative_path, NULL)) STORED,
    title VARCHAR(200) NOT NULL DEFAULT '',
    description VARCHAR(500) NOT NULL DEFAULT '',
    sha256 CHAR(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
    size_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    line_count INT UNSIGNED NOT NULL DEFAULT 0,
    tags_json JSON NOT NULL,
    visibility VARCHAR(32) NOT NULL DEFAULT 'private',
    supersedes_note_id CHAR(36) COLLATE utf8mb4_bin NULL,
    withdrawn_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (note_id),
    UNIQUE KEY uk_wisp_work_notes_idem (employee_id, idempotency_key),
    UNIQUE KEY uq_work_notes_emp_active_path (employee_id, active_path),
    KEY idx_wisp_work_notes_owner_vis (employee_id, withdrawn_at, visibility, updated_at),
    KEY idx_wisp_work_notes_owner_cat (employee_id, withdrawn_at, category, updated_at),
    KEY idx_wisp_work_notes_supersedes (supersedes_note_id),
    KEY idx_wisp_work_notes_public (visibility, withdrawn_at, employee_id, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_relays (
    relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    correlation_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    parent_relay_id CHAR(36) COLLATE utf8mb4_bin NULL,
    from_employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    to_employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    intent VARCHAR(32) NOT NULL,
    hop_count INT NOT NULL DEFAULT 0,
    no_reply_needed TINYINT(1) NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'waiting_reply',
    summary TEXT NOT NULL,
    expected_items_json JSON NOT NULL,
    reply_summary TEXT NULL,
    cited_note_ids_json JSON NOT NULL,
    cited_artifact_ids_json JSON NULL,
    owner_notified_at DATETIME(6) NULL,
    voice_reminded_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (relay_id),
    KEY idx_wisp_relays_corr (correlation_id, created_at),
    KEY idx_wisp_relays_to_status (to_employee_id, status, updated_at),
    KEY idx_wisp_relays_from_status (from_employee_id, status, updated_at),
    KEY idx_wisp_relays_voice_remind (to_employee_id, status, voice_reminded_at, correlation_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_guidance_notes (
    guidance_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    topic VARCHAR(128) NOT NULL,
    guidance_text TEXT NOT NULL,
    source_summary VARCHAR(500) NULL,
    source_event_id CHAR(36) COLLATE utf8mb4_bin NULL,
    idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    expires_at DATETIME(6) NULL,
    consumed_at DATETIME(6) NULL,
    producer_agent VARCHAR(64) NOT NULL DEFAULT 'frozen_avatar',
    priority TINYINT NOT NULL DEFAULT 50,
    dedup_key VARCHAR(128) COLLATE utf8mb4_bin NULL,
    remind_interval_hours INT NOT NULL DEFAULT 12,
    max_reminders INT NOT NULL DEFAULT 3,
    remind_count INT NOT NULL DEFAULT 0,
    next_remind_at DATETIME(6) NULL,
    last_reminded_at DATETIME(6) NULL,
    last_wisp_updated_at DATETIME(6) NULL,
    progress_notes_json JSON NULL,
    resolution_summary TEXT NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (guidance_id),
    KEY idx_wisp_guidance_employee_status_expires (employee_id, status, expires_at),
    INDEX idx_wisp_guidance_source_event (source_event_id),
    UNIQUE KEY uk_wisp_guidance_idem (employee_id, idempotency_key),
    KEY idx_wisp_guidance_box_inject (employee_id, status, next_remind_at, priority, created_at),
    KEY idx_wisp_guidance_patrol (status, expires_at, next_remind_at),
    KEY idx_wisp_guidance_dedup (employee_id, dedup_key, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_employee_pins (
    pin_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    pin_hash CHAR(64) COLLATE utf8mb4_bin NOT NULL,
    one_time TINYINT(1) NOT NULL DEFAULT 0,
    expires_at DATETIME(6) NULL,
    used_at DATETIME(6) NULL,
    revoked_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (pin_id),
    UNIQUE KEY uk_wisp_employee_pins_hash (pin_hash),
    KEY idx_wisp_employee_pins_emp (employee_id, revoked_at, expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_events (
    event_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    title VARCHAR(200) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'open',
    merged_into_event_id CHAR(36) COLLATE utf8mb4_bin NULL,
    summary TEXT NOT NULL,
    participant_ids_json JSON NOT NULL,
    root_employee_ids_json JSON NOT NULL,
    leaf_employee_ids_json JSON NOT NULL,
    stage2_status VARCHAR(32) NOT NULL DEFAULT 'pending',
    stage2_findings_json JSON NOT NULL,
    closure_check_json JSON NOT NULL,
    closed_at DATETIME(6) NULL,
    creation_idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NULL,
    ontology_synced_version INT NOT NULL DEFAULT 0,
    first_relay_at DATETIME(6) NULL,
    last_relay_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id),
    UNIQUE KEY uk_wisp_events_idem (creation_idempotency_key),
    INDEX idx_wisp_events_status_last (status, last_relay_at),
    INDEX idx_wisp_events_stage2_status (stage2_status, updated_at),
    INDEX idx_wisp_events_ontology_sync (status, ontology_synced_version, version),
    INDEX idx_wisp_events_merged_into (merged_into_event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_event_items (
    event_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    role_in_event VARCHAR(32) NOT NULL DEFAULT 'intermediate',
    hop_order INT NOT NULL DEFAULT 0,
    claimed_by_run_id VARCHAR(64) NULL,
    claimed_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id, relay_id),
    INDEX idx_wisp_event_items_relay (relay_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_event_edges (
    event_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    parent_relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    child_relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    edge_type VARCHAR(32) NOT NULL DEFAULT 'continue',
    link_basis VARCHAR(32) NOT NULL DEFAULT 'llm_inferred',
    evidence_note_id CHAR(36) COLLATE utf8mb4_bin NULL,
    reason VARCHAR(200) NOT NULL DEFAULT '',
    claimed_by_run_id VARCHAR(64) NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id, parent_relay_id, child_relay_id),
    INDEX idx_wisp_event_edges_child (event_id, child_relay_id),
    INDEX idx_wisp_event_edges_parent (event_id, parent_relay_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_external_references (
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    ref_type VARCHAR(16) COLLATE utf8mb4_bin NOT NULL,
    ref_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    source VARCHAR(32) NOT NULL DEFAULT 'viewed',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_referenced_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (employee_id, ref_type, ref_id),
    KEY idx_wisp_ext_refs_owner_time (employee_id, ref_type, last_referenced_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
    """CREATE TABLE IF NOT EXISTS wisp_chat_turn_citations (
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    task_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    ref_type VARCHAR(16) COLLATE utf8mb4_bin NOT NULL,
    ref_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    position INT NOT NULL DEFAULT 0,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (employee_id, task_id, ref_type, ref_id),
    KEY idx_wisp_turn_citations_owner_task (employee_id, task_id, position)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci""",
)


def get_all_baseline_ddl_statements() -> tuple[str, ...]:
    """返回完整 16 表基线 DDL（5 张 agent-core 框架表 + 11 张 wisp_* 业务表），仅作独立契约核对。"""
    agent_core_stmts = tuple(
        stmt.strip() for stmt in schema_sql("mysql").split(";") if stmt.strip()
    )
    return (*agent_core_stmts, *WISP_SCHEMA_DDL_STATEMENTS)


class MySQLResource:
    """统一管理 asyncmy 连接池、UTC 会话时区与 agent-core 框架表校验。"""

    def __init__(self, settings: MySQLSettings) -> None:
        self.settings = settings
        self.pool: asyncmy.Pool | None = None
        self.storage: MySQLStorage | None = None

    async def start(self, *, minsize: int = 1, maxsize: int = 10) -> MySQLStorage:
        """建立连接池，强制会话 UTC 时区，并完成 MySQLStorage.connect 校验。"""
        if self.pool is not None and self.storage is not None:
            return self.storage
        pool = await asyncmy.create_pool(
            host=self.settings.host,
            port=self.settings.port,
            user=self.settings.user,
            password=self.settings.password.get_secret_value(),
            db=self.settings.database,
            minsize=minsize,
            maxsize=maxsize,
            connect_timeout=self.settings.connect_timeout_seconds,
            charset="utf8mb4",
            autocommit=False,
            init_command="SET time_zone = '+00:00'",
        )
        try:
            storage = await MySQLStorage.connect(pool)
        except BaseException:
            pool.close()
            await pool.wait_closed()
            raise
        self.pool = pool
        self.storage = storage
        return storage

    def require_pool(self) -> asyncmy.Pool:
        """确保连接池已初始化，避免静默使用空句柄。"""
        if self.pool is None:
            raise RuntimeError("MySQL 连接池尚未初始化，请先调用 start()。")
        return self.pool

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        """借用只读连接；结束后回滚未提交事务并归还连接池。"""
        pool = self.require_pool()
        async with pool.acquire() as conn:
            try:
                yield conn
            finally:
                await conn.rollback()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Any]:
        """提供显式 InnoDB 事务游标上下文，异常时自动回滚。"""
        pool = self.require_pool()
        async with pool.acquire() as conn:
            await conn.begin()
            try:
                async with conn.cursor() as cur:
                    yield cur
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise

    async def close(self) -> None:
        """关闭连接池并清理引用。"""
        pool = self.pool
        self.pool = None
        self.storage = None
        if pool is not None:
            pool.close()
            await pool.wait_closed()
