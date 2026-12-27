# 前台个人 Wisp MySQL 8.4 五表数据契约

> **文档状态声明：** **本文件为设计契约，建表 DDL 随 `wisp-deploy/mysql/init/002-wisp-schema.sql` 维护；`wisp-be/app/` 尚未编写对应业务代码。** 文中严格区分：
>
> - **已确认的事实与选型**：阶段一采用单公司独立部署，平面 2 关系型数据库已确认选用 **`MySQL 8.4 LTS`**（容器镜像 `mysql:8.4`），与 `agent-core[mysql]`（`asyncmy`、`schema_sql("mysql")` 创建的 5 张框架表）**同库分前缀共存**；业务侧首版固定设 **5 张 `wisp_*` 表**（`wisp_employees`、`wisp_artifacts`、`wisp_work_notes`、`wisp_relays`、`wisp_guidance_notes`，合计 **10 张表**），无 `wisp_tenants` 与冗余 `tenant_id`。
> - **待后续落地与确认项**：应用层仓储代码、归档保留周期与定期备份频率均待后续开发与运维任务落地。

---

## 1. 单公司 MySQL 8.4 共库定位与表命名隔离

| 属性 | 说明 |
| --- | --- |
| **权威存储** | 单公司独立实例 **MySQL 8.4 LTS**（与 `agent-core` `MySQLStorage` 共库；使用分项 `MYSQL_*` 配置：`MYSQL_HOST` / `MYSQL_PORT=10306`（部署期容器内固定 `mysql:3306`）/ `MYSQL_DATABASE=wisp` / `MYSQL_USER=wisp` / `MYSQL_PASSWORD` / `MYSQL_CONNECT_TIMEOUT_SECONDS` / `MYSQL_OPERATION_TIMEOUT_SECONDS`） |
| **主键与唯一约束** | 员工表采用 `employee_id` 主键与 `auth_subject`/`wisp_tree_id` 唯一约束；其余 4 张业务表采用 `CHAR(36)` RFC 4122 v4 UUID 主键；`wisp_work_notes` 另设 `UNIQUE(employee_id, idempotency_key)` |
| **所属主体与可见范围** | 单公司部署无 `wisp_tenants` 与 `tenant_id`；唯一隔离键为服务端可信会话注入的 `owner_employee_id`（表列 `employee_id`，协同表为 `from_employee_id` / `to_employee_id`） |
| **保留周期与备份** | 避免物理删除：`wisp_work_notes` 与 `wisp_artifacts` 采用 `withdrawn_at` 逻辑撤回；`wisp_employees` 采用 `status` 停用（`inactive \| suspended`）；`wisp_relays` 采用 `status='closed'` 终结归档；`wisp_guidance_notes` 采用 `status='consumed' \| 'dismissed'` 与过期自动过滤；具体保留周期与备份频率待运维负责人确认 |

### 1.1 与 `agent-core` 5 张框架表共库零冲突核对

依据 `agent-core/src/agent_core/adapters/schema/mysql.sql`，`schema_sql("mysql")` 自动创建以下 **5 张框架表**；首版 5 张业务表统一使用 `wisp_` 前缀，与框架表**零表名冲突**（共 **10 张表**）：

| 归属 | 表名 | 职责定位 | 首版运行态说明 |
| --- | --- | --- | --- |
| `agent-core` 框架表 | `records` | 会话任务、队列、工作区与对话原文轨迹 | **兜底原始交互留痕**（首版不另建 `wisp_raw_interactions`） |
| `agent-core` 框架表 | `spaces` | 内置向量空间元信息 | 启用 `hy-memory` 时无内置空间写入 |
| `agent-core` 框架表 | `memory` | 内置任务树向量记忆表 | 关闭内置记忆且 `Models.embedding=None` 时**零写入** |
| `agent-core` 框架表 | `file_notes` | 内置文件笔记索引表 | 首版原件元数据权威在 `wisp_artifacts` |
| `agent-core` 框架表 | `agent_core_schema` | 框架 Schema 版本标记表 | 由 `agent-core` 内部维护 |
| `wisp-be` 业务表 | `wisp_employees` | 单公司员工花名册、Wisp 映射与语音免打扰态 | 本契约定义 |
| `wisp-be` 业务表 | `wisp_artifacts` | 上传原件元数据与 Sealed Holding Area 隔离状态 | 本契约定义（原件本体存平面 3） |
| `wisp-be` 业务表 | `wisp_work_notes` | 员工可控可见性、可纠偏/撤回的工作要点台账 | 本契约定义 |
| `wisp-be` 业务表 | `wisp_relays` | 跨 Wisp 异步协同流水、状态机与单次提醒标记 | 本契约定义 |
| `wisp-be` 业务表 | `wisp_guidance_notes` | 分身留小纸条与前台提示队列（供 `dynamic_context_provider` 自动注入） | 本契约定义 |

### 1.2 首版显式省略的表说明

- **不建 `wisp_tenants`（亦无冗余 `tenant_id`）**：阶段一为单公司独立部署，公司级策略收口至应用配置与 `.env`；若未来拓展多租户 SaaS 再独立规划迁移。
- **不建 `wisp_raw_interactions`**：原始文字与语音转写交互轨迹直接由 `agent-core` `MySQLStorage` 的 `records` 表统一留痕，避免双份写入漂移。
- **不建 `wisp_audit_logs`**：首版由 `wisp_work_notes` 纠偏链/`withdrawn_at`、`wisp_artifacts` 隔离/撤回时间戳、`wisp_relays` 全生命周期流转字段与 `agent-core` 私有审计兜底；后续若有合规独立审计仓库需求再按增量演进。

---

## 2. 五张 `wisp_*` 业务表精确定义与 MySQL 8.4 基线 DDL

> **MySQL 8.4 DDL 铁律：**
>
> 1. 所有业务表统一使用 `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`；UUID 与标识键列显式使用 `COLLATE utf8mb4_bin` 以保证精确区分大小写比较与索引一致。
> 2. 所有时间字段统一使用 `DATETIME(6)` 存储 **UTC 时间**；MySQL 连接会话必须强制设置 `time_zone = '+00:00'`（UTC）以确保 `CURRENT_TIMESTAMP(6)` 严格输出 UTC，且应用 SQL 中显式时间赋值统一使用 `UTC_TIMESTAMP(6)`（禁止混用 `NOW(6)` 或本地时区）。
> 3. **MySQL 8 中 `JSON` 列严禁声明字面默认值（例如禁止写 `DEFAULT '[]'` 或 `DEFAULT '{}'`）**；本契约全部 `JSON NOT NULL` 列均省略 SQL 默认值，由应用层在写入时显式校验并传入合法 JSON 数组（如 `[]`）。
> 4. 可执行空卷初始化 SQL 统一沉淀于 `wisp-deploy/mysql/init/002-wisp-schema.sql`，与本文 DDL 保持逐字一致。

### 2.1 `wisp_employees`（单公司员工花名册与 Wisp 映射）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 应用生成/同步 | 服务端 | 内部标识 | 主键；全系统唯一可信隔离键（对应 `owner_employee_id`） |
| `display_name` | `VARCHAR(128)` | 否 | 无 | 管理员/同步 | 公开业务字段 | 员工姓名，纳入复合索引 `idx_wisp_employees_lookup (status, department, display_name)` 供 `find_colleague_wisp` 检索 |
| `aliases_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 管理员/员工 | 公开业务字段 | 常用昵称/英文名/岗位别名数组 |
| `department` | `VARCHAR(128)` | 否 | `''` | 管理员/同步 | 公开业务字段 | 部门名称，纳入复合索引 `idx_wisp_employees_lookup (status, department, display_name)` 辅助同事检索 |
| `title` | `VARCHAR(128)` | 否 | `''` | 管理员/同步 | 公开业务字段 | 岗位/职务说明 |
| `auth_subject` | `VARCHAR(255)`（`utf8mb4_bin`） | 否 | 无 | 认证系统 | 敏感内部标识 | 外部/本地认证主体标识，**UNIQUE**；严禁暴露给模型 |
| `wisp_tree_id` | `VARCHAR(128)`（`utf8mb4_bin`） | 否 | 无 | 服务端 | 内部标识 | 绑定 `agent-core` `AgentRuntime` 的常驻会话树 ID，**UNIQUE**；严禁暴露给模型 |
| `voice_dnd` | `TINYINT(1)` | 否 | `0` | 员工偏好 | 公开业务字段 | 语音主动提醒免打扰开关（`0` 允许 / `1` 免打扰） |
| `status` | `VARCHAR(32)` | 否 | `'active'` | 管理员/同步 | 公开业务字段 | 账号状态：`active \| inactive \| suspended` |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_employees (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.2 `wisp_artifacts`（上传原件元数据与隔离状态）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `artifact_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键；媒体件可同步用作 `AttachmentReference.file_id` |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端会话 | 内部标识 | 归属主人 ID，强制隔离查询依据 |
| `storage_uri` | `VARCHAR(512)` | 否 | 无 | 宿主上传服务 | 敏感内部标识 | 平面 3 原件存储定位 URI；严禁暴露给模型 |
| `filename` | `VARCHAR(255)` | 否 | 无 | 客户端上传（已清洗） | 业务字段 | 展示文件名 |
| `mime_type` | `VARCHAR(128)` | 否 | 无 | 服务端检测 | 业务字段 | 实测 MIME 类型（不轻信扩展名） |
| `size_bytes` | `BIGINT UNSIGNED` | 否 | 无 | 服务端统计 | 业务字段 | 原件字节大小 |
| `sha256` | `CHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端计算 | 内部控制 | 小写十六进制内容摘要，用于完整性校验与去重排查 |
| `sensitivity_level` | `VARCHAR(32)` | 否 | `'unclassified'` | 配置/定级流程 | 控制字段 | 敏感定级：`unclassified \| public \| internal \| sensitive` |
| `approval_status` | `VARCHAR(32)` | 否 | `'pending'` | 隔离审批流 | 控制字段 | Sealed Holding Area 状态：`pending \| approved \| rejected`；仅 `approved` 可离开隔离区 |
| `withdrawn_at` | `DATETIME(6)` | 是 | `NULL` | 员工/审批撤回 | 控制字段 | 逻辑撤回时间（UTC），非空则禁止读取与共享 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_artifacts (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.3 `wisp_work_notes`（个人工作要点与方案 A 共享池）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `note_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键；供 `cited_note_ids` 与纠偏链引用 |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端会话 | 内部标识 | 归属主人 ID，强制隔离键 |
| `source_task_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 是 | `NULL` | 宿主上下文 | 内部溯源 | 关联 `agent-core` 任务 ID；严禁回灌模型 |
| `source_message_id` | `VARCHAR(128)`（`utf8mb4_bin`） | 是 | `NULL` | 宿主上下文 | 内部溯源 | 关联本轮原始交互消息 ID；严禁回灌模型 |
| `idempotency_key` | `VARCHAR(128)`（`utf8mb4_bin`） | 否 | 无 | 工具入参或宿主摘要 | 内部控制 | 与 `employee_id` 构成唯一键防重复落账 |
| `category` | `VARCHAR(64)` | 否 | 无 | 工具入参 | 业务字段 | 要点类别（如 `fact \| process \| knowhow \| decision \| todo \| other`） |
| `content` | `TEXT` | 否 | 无 | 工具入参 | 业务内容 | 自包含工作事实/诀窍/决定正文 |
| `tags_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 工具入参 | 业务字段 | 自由标签字符串数组 |
| `visibility` | `VARCHAR(32)` | 否 | `'private'` | 工具/前端轻开关 | 控制字段 | 可见性：`private \| shareable`，默认保守 `private` |
| `supersedes_note_id` | `CHAR(36)`（`utf8mb4_bin`） | 是 | `NULL` | `mark_correction_or_withdraw` | 内部控制 | 纠偏链指针，指向被替代的旧 `note_id` |
| `withdrawn_at` | `DATETIME(6)` | 是 | `NULL` | `mark_correction_or_withdraw`/前端 | 控制字段 | 逻辑撤回时间（UTC）；非空立即退出召回与共享 |
| `version` | `INT` | 否 | `1` | 服务端 | 内部控制 | 乐观锁版本号，覆盖可见性切换与撤回 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_work_notes (
    note_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    source_task_id VARCHAR(64) COLLATE utf8mb4_bin NULL,
    source_message_id VARCHAR(128) COLLATE utf8mb4_bin NULL,
    idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    category VARCHAR(64) NOT NULL,
    content TEXT NOT NULL,
    tags_json JSON NOT NULL,
    visibility VARCHAR(32) NOT NULL DEFAULT 'private',
    supersedes_note_id CHAR(36) COLLATE utf8mb4_bin NULL,
    withdrawn_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (note_id),
    UNIQUE KEY uk_wisp_work_notes_idem (employee_id, idempotency_key),
    KEY idx_wisp_work_notes_owner_vis (employee_id, withdrawn_at, visibility, updated_at),
    KEY idx_wisp_work_notes_owner_cat (employee_id, withdrawn_at, category, updated_at),
    KEY idx_wisp_work_notes_supersedes (supersedes_note_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.4 `wisp_relays`（跨 Wisp 异步协同流水）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `relay_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键；单条协同流水记录 |
| `correlation_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 业务关联键 | 串联同一轮跨同事协同对话；亦用于语音提醒去重 |
| `parent_relay_id` | `CHAR(36)`（`utf8mb4_bin`） | 是 | `NULL` | 工具入参 | 内部关联键 | 指向前序 `relay_id`，用于追溯链条与递增跳数 |
| `from_employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端会话 | 内部标识 | 发起方员工 ID |
| `to_employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 协同目标校验 | 内部标识 | 接收方员工 ID |
| `intent` | `VARCHAR(32)` | 否 | 无 | 工具入参/宿主回执 | 业务字段 | 动作意图：`ask \| notify \| handoff \| reply \| close`（工具 `send_wisp_message` 仅允许 `ask \| notify \| handoff`；`reply \| close` 仅限经 `resolve_relay` 门禁后由宿主内部记录/回执） |
| `hop_count` | `INT` | 否 | `0` | 服务端计算 | 控制字段 | 转发跳数，强受 `WISP_MAX_HOPS`（默认 `3`）上限限制 |
| `no_reply_needed` | `TINYINT(1)` | 否 | `0` | 工具入参 | 控制字段 | 无需回复标志（`1` 无需回复，遏制客套往返） |
| `status` | `VARCHAR(32)` | 否 | `'waiting_reply'` | 状态机 | 业务字段 | 5 态：`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed` |
| `summary` | `TEXT` | 否 | 无 | 工具入参 | 业务内容 | 脱敏协同诉求摘要（严禁含 `private` 或隔离原件正文） |
| `expected_items_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 工具入参 | 业务字段 | 期望对方确认或补充的事项清单数组 |
| `reply_summary` | `TEXT` | 是 | `NULL` | `resolve_relay` | 业务内容 | 回复摘要 |
| `cited_note_ids_json` | `JSON` | 否 | **无（应用写入 `[]`）** | `resolve_relay` | 控制字段 | 引用的本人 `wisp_work_notes.note_id` UUID 数组；直答时**强制非空** |
| `owner_notified_at` | `DATETIME(6)` | 是 | `NULL` | 服务端 | 控制字段 | 方案 A 直答后向接收方主人留透明通知的时间戳（UTC） |
| `voice_reminded_at` | `DATETIME(6)` | 是 | `NULL` | 语音提醒服务 | 控制字段 | 同一 `correlation_id` 首次主动语音提醒时间戳（UTC），用于单次去重 |
| `version` | `INT` | 否 | `1` | 服务端 | 内部控制 | 乐观锁版本号，防止并发流转覆盖 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_relays (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.5 `wisp_guidance_notes`（分身小纸条与前台提示队列）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `guidance_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键；严禁暴露给模型 |
| `employee_id` | `VARCHAR(128)`（`utf8mb4_bin`） | 否 | 无 | 写入方/可信归属 | 内部标识 | 归属员工 ID，纳入复合索引 `idx_wisp_guidance_employee_status_expires` |
| `topic` | `VARCHAR(128)` | 否 | 无 | 冻结分身/后续写入工具 | 业务字段 | 简短提示主题，供 `dynamic_context_provider` 精简展示 |
| `guidance_text` | `TEXT` | 否 | 无 | 冻结分身/后续写入工具 | 业务内容 | 希望前台在合适时机顺口问一句或提醒的脱敏短提示 |
| `source_summary` | `VARCHAR(500)` | 是 | `NULL` | 冻结分身/后续写入工具 | 内部溯源 | 来源摘要说明（不进模型前缀） |
| `status` | `VARCHAR(32)` | 否 | `'active'` | 状态机 | 业务字段 | 状态：`active \| consumed \| dismissed` |
| `expires_at` | `DATETIME(6)` | 是 | `NULL` | 写入策略 | 控制字段 | 过期时间（UTC）；非空且已过期则自动过滤不再注入 |
| `consumed_at` | `DATETIME(6)` | 是 | `NULL` | 消费回写 | 控制字段 | 标记为 `consumed` 的时间（UTC），实现消费去重 |
| `version` | `INT` | 否 | `1` | 服务端 | 内部控制 | 乐观锁版本号，防止并发消费覆盖 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_guidance_notes (
    guidance_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    employee_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    topic VARCHAR(128) NOT NULL,
    guidance_text TEXT NOT NULL,
    source_summary VARCHAR(500) NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    expires_at DATETIME(6) NULL,
    consumed_at DATETIME(6) NULL,
    version INT NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (guidance_id),
    KEY idx_wisp_guidance_employee_status_expires (employee_id, status, expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

---

## 3. 状态机、乐观锁并发、逻辑撤回与 `cited_note_ids` 门禁校验

### 3.1 `wisp_work_notes` 纠偏链与逻辑撤回

- **纠偏（`correct`）**：单事务内写入一条携带 `supersedes_note_id = 旧 note_id` 的新记录，同时将旧记录标记 `withdrawn_at = UTC_TIMESTAMP(6)`、`version = version + 1`；历史记录永不物理删除。
- **撤回（`withdraw`）**：条件更新 `WHERE note_id = ? AND employee_id = ? AND version = ? AND withdrawn_at IS NULL`；若 `withdrawn_at` 已非空，直接幂等返回 `no_change=true`。撤回生效后立即退出 `recall_my_context` 与 `cited_note_ids` 可用池。
- **写入幂等**：重复触发相同 `(employee_id, idempotency_key)` 时捕获唯一键冲突并回查已有记录，不产生重复笔记。

### 3.2 `wisp_artifacts` 隔离审批状态机

| 当前状态 | 触发动作 | 目标状态 | 进入条件与隔离边界 | 并发约束 |
| --- | --- | --- | --- | --- |
| 新上传 | 宿主自动落盘登记 | `pending` | 默认 `sensitivity_level='unclassified'`，进入 Sealed Holding Area | 唯一 UUID 主键 |
| `pending` | 人类审批通过 | `approved` | 须核验审批人权限；放行前严禁外泄至协同或后续入图 | `WHERE artifact_id = ? AND approval_status = 'pending' AND withdrawn_at IS NULL` |
| `pending` | 人类驳回 | `rejected` | 保留元数据与隔离态，禁止外泄与后续入图 | 同上 |
| 任意未撤回态 | 主人/管理员撤回 | 维持原审批态 + `withdrawn_at` 非空 | 立即退出 `inspect_artifact`、召回与所有下游范围 | 重复撤回幂等 |

### 3.3 `wisp_relays` 五态迁移表

| 当前状态 | 触发动作 | 目标状态 | 进入条件与原子写入范围 | 并发与幂等约束 |
| --- | --- | --- | --- | --- |
| 新建（`ask \| handoff`） | `send_wisp_message` | `waiting_reply` | 必须 `no_reply_needed=0`；校验目标在职、`hop_count <= WISP_MAX_HOPS`（续聊须核验父记录同 `correlation_id`、主人属参与方且非待回复父记录接收方）；写流水并投递信箱 | 防重指纹校验 |
| 新建（`notify`） | `send_wisp_message` | `closed` | 必须 `no_reply_needed=1`（`ask \| handoff \| notify` 与 `no_reply_needed` 非法组合返回 `correctable`）；无需回复直达终态 | 同上 |
| `waiting_reply` | `resolve_relay(reply_direct)` | `answered_direct` | **唯一回复门禁**：同事务锁目标行并按 `note_id ASC` 锁校验 `cited_note_ids`（见 §3.4）；写 `reply_summary`、`cited_note_ids_json`、`owner_notified_at`，提交成功后投递 `intent='reply'` 异步回执 | `WHERE relay_id = ? AND to_employee_id = ? AND status = 'waiting_reply' AND version = ?` |
| `waiting_reply` | `resolve_relay(request_owner_review)` | `pending_owner_review` | 无法满足直答条件时转交主人确认，不发外发回复 | `WHERE relay_id = ? AND to_employee_id = ? AND status = 'waiting_reply' AND version = ?` |
| `pending_owner_review` | `resolve_relay(reply_after_confirm)` | `answered_confirmed` | 经主人明确确认后写 `reply_summary`（可选 `cited_note_ids_json`），提交成功后投递 `intent='reply'` 异步回执 | `WHERE relay_id = ? AND to_employee_id = ? AND status = 'pending_owner_review' AND version = ?` |
| `waiting_reply` / `pending_owner_review` / `answered_direct` / `answered_confirmed` | `resolve_relay(close)` | `closed` | **唯一关闭门禁**：显式终结会话并按需投递 `intent='close'` 异步回执；已在 `closed` 时幂等返回 `no_change=true` | `WHERE relay_id = ? AND version = ?`（涉收发双方鉴权） |

- **可串行化单次语音抢占协议（严禁对 `correlation_id` 整列加 `UNIQUE` 约束，保留多跳能力）**：发起主动语音提醒前，在 **InnoDB 同一事务**内执行：
  1. 锁定同 `correlation_id` 链中唯一稳定的根记录：`SELECT relay_id FROM wisp_relays WHERE correlation_id = ? AND parent_relay_id IS NULL ORDER BY created_at ASC, relay_id ASC LIMIT 1 FOR UPDATE`，将同链多行及后续新增跳行的并发抢占严格串行化；
  2. 同事务使用当前读复核整链未提醒：`SELECT COUNT(*) FROM wisp_relays WHERE correlation_id = ? AND voice_reminded_at IS NOT NULL FOR UPDATE` 必须等于 `0`；同时以当前读锁定目标行，核验可信归属 `to_employee_id = owner_employee_id`、`status = 'pending_owner_review'`、`voice_reminded_at IS NULL` 且 `version = expected_version`；
  3. 同步复核公司开关 `WISP_VOICE_PROACTIVE_ENABLED = true`、`wisp_employees.voice_dnd = 0`（且 `status = 'active'`），以及语音在线且非 VAD 活跃、非播报中、已过 `WISP_VOICE_COOLDOWN_SECONDS` 冷却窗；
  4. 全部通过后仅更新目标单行并递增版本：`UPDATE wisp_relays SET voice_reminded_at = UTC_TIMESTAMP(6), version = version + 1 WHERE relay_id = ? AND correlation_id = ? AND to_employee_id = ? AND status = 'pending_owner_review' AND voice_reminded_at IS NULL AND version = ?`，确认受影响行数 `= 1` 并 `COMMIT`；
  5. **仅事务提交且影响行数 `= 1` 的唯一赢家播报** 1～2 句短问讯；抢占失败、已有标记、版本/状态变化或门禁失效一律回滚保持静默（仅留小红点与卡片）。因 VAD/播报/冷却窗静默等待后再次唤醒时，必须重新走完上述前置检查与抢占协议。

### 3.4 方案 A `cited_note_ids` 服务端串行化强校验门禁

当 `resolve_relay` 以 `action='reply_direct'` 调用时，**仅靠提示词与普通 `COUNT(*)` 快照读不足以防止并发撤回/降级窗口泄密**，服务端必须在**同一 InnoDB 事务**内按以下锁顺序执行强校验：

1. 将 `cited_note_ids` 去重、校验为**非空**合法 UUID v4 列表，并按 `note_id ASC` 升序排序（统一加锁顺序防死锁）；
2. 先锁定目标 `wisp_relays` 行：`SELECT relay_id, to_employee_id, status, version FROM wisp_relays WHERE relay_id = ? FOR UPDATE`，核验 `to_employee_id = owner_employee_id`、`status = 'waiting_reply'`、`version = expected_version`；
3. 对引用笔记加锁当前读并**持锁直至事务 `COMMIT`**：`SELECT note_id, visibility, withdrawn_at FROM wisp_work_notes WHERE employee_id = ? AND note_id IN (...) ORDER BY note_id ASC FOR SHARE`（或 `FOR UPDATE`），与任何并发撤回或降级为 `private` 的排他写锁严格串行化；
4. 校验锁定行数等于去重后的 `len(cited_note_ids)`，且每行当前值均满足 `visibility = 'shareable' AND withdrawn_at IS NULL`；
5. 若任一条件不满足，**立即回滚并拒绝请求**（返回 `correctable`，说明存在无效、非本人、`private` 或已撤回引用，不泄露明细给发起方），**严禁写入 `answered_direct` 或向信箱发送任何消息**；仅在同事务更新 `wisp_relays` 并 `COMMIT` 成功后，才触发 `intent='reply'` 出站信箱投递。

### 3.5 `wisp_guidance_notes` 状态机、过期过滤与条数上限

| 当前状态 | 触发动作 | 目标状态 | 进入条件与原子写入范围 | 并发与幂等约束 |
| --- | --- | --- | --- | --- |
| 新写入 | 未来冻结分身专属工具 `leave_guidance_note` | `active` | 校验当前员工有效未过期条数不超过 `WISP_GUIDANCE_MAX_ACTIVE`（默认 `5`）；超限拒绝或淘汰策略由后续任务细化 | 唯一 UUID 主键 |
| `active` | 前台顺口问完/提示完毕 | `consumed` | 同事务写入 `consumed_at = UTC_TIMESTAMP(6)`、`version = version + 1`，实现消费去重不再注入 | `WHERE guidance_id = ? AND employee_id = ? AND status = 'active' AND version = ?` |
| `active` | 主人忽略/取消或管理员撤回 | `dismissed` | 退出注入队列，不物理删除 | 同上 |

- **过期自动过滤**：`dynamic_context_provider` 查询时固定限定 `employee_id = owner_employee_id AND status = 'active' AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6))`，按 `created_at ASC` 取最多 `WISP_GUIDANCE_MAX_ACTIVE` 条（仅向模型注入 `topic` 与 `guidance_text`，严禁注入 `guidance_id` 或 `source_summary`）。

---

## 4. 迁移、备份与脱敏样例记录

### 4.1 迁移、回滚与备份恢复说明

- **历史数据兼容与演进**：后续新增非空业务列须先以可空或带默认值方式上线（`JSON` 列除外，由应用层补默认值），回填完成后再收紧校验；未来若演进为多租户或独立审计表，须单立增量迁移任务。
- **迁移回滚**：每次变更 DDL 前保留只增不改的版本迁移记录与回滚说明；严禁在生产库直接 `DROP TABLE` 清空业务台账。
- **权威库备份与派生记忆重建**：MySQL 8.4 中 `wisp_*` 五表与 `agent-core` `records` 为**唯一权威数据**，需按运维策略做定时全量备份与 binlog 增量备份；`HY_MEMORY_STORAGE_DIR`（默认 `./data/hy_memory`）为可恢复的长期记忆派生存储，需定期快照并在需要时结合 `wisp_work_notes` 与 `records` 进行核对修复。

### 4.2 脱敏样例记录（合法虚构 RFC 4122 v4 UUID）

以下样例展示员工 A 向员工 B 问询、员工 B 凭一条已标记 `shareable` 且未撤回的 `wisp_work_notes` 直接透明回复后的完整跨表引用一致性（全部 ID 为互异合法虚构 RFC 4122 v4 UUID，`sha256` 为虚构 64 位小写十六进制）：

```json
{
  "wisp_employees": [
    {
      "employee_id": "e5555555-5555-4555-8555-555555555555",
      "display_name": "张明",
      "aliases_json": ["Ming", "老张"],
      "department": "交付中心",
      "title": "项目经理",
      "auth_subject": "oidc|demo-emp-a",
      "wisp_tree_id": "wisp-tree-emp-a",
      "voice_dnd": 0,
      "status": "active",
      "created_at": "2026-12-27T01:00:00.000000Z",
      "updated_at": "2026-12-27T01:00:00.000000Z"
    },
    {
      "employee_id": "f6666666-6666-4666-8666-666666666666",
      "display_name": "李华",
      "aliases_json": ["Hua"],
      "department": "研发平台部",
      "title": "后端负责人",
      "auth_subject": "oidc|demo-emp-b",
      "wisp_tree_id": "wisp-tree-emp-b",
      "voice_dnd": 0,
      "status": "active",
      "created_at": "2026-12-27T01:05:00.000000Z",
      "updated_at": "2026-12-27T01:05:00.000000Z"
    }
  ],
  "wisp_artifacts": [
    {
      "artifact_id": "a1111111-1111-4111-8111-111111111111",
      "employee_id": "f6666666-6666-4666-8666-666666666666",
      "storage_uri": "local://sealed/2026/12/a1111111-1111-4111-8111-111111111111.pdf",
      "filename": "release-checklist-example.pdf",
      "mime_type": "application/pdf",
      "size_bytes": 48120,
      "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "sensitivity_level": "unclassified",
      "approval_status": "pending",
      "withdrawn_at": null,
      "created_at": "2026-12-27T02:00:00.000000Z",
      "updated_at": "2026-12-27T02:00:00.000000Z"
    }
  ],
  "wisp_work_notes": [
    {
      "note_id": "b2222222-2222-4222-8222-222222222222",
      "employee_id": "f6666666-6666-4666-8666-666666666666",
      "source_task_id": "task-demo-001",
      "source_message_id": "msg-demo-001",
      "idempotency_key": "idem-release-window-20261227",
      "category": "process",
      "content": "常规发版窗口为每周四 20:00 至 21:00（北京时间），需提前半天冻结配置。",
      "tags_json": ["发版", "窗口"],
      "visibility": "shareable",
      "supersedes_note_id": null,
      "withdrawn_at": null,
      "version": 1,
      "created_at": "2026-12-27T02:10:00.000000Z",
      "updated_at": "2026-12-27T02:10:00.000000Z"
    }
  ],
  "wisp_relays": [
    {
      "relay_id": "c3333333-3333-4333-8333-333333333333",
      "correlation_id": "d4444444-4444-4444-8444-444444444444",
      "parent_relay_id": null,
      "from_employee_id": "e5555555-5555-4555-8555-555555555555",
      "to_employee_id": "f6666666-6666-4666-8666-666666666666",
      "intent": "ask",
      "hop_count": 1,
      "no_reply_needed": 0,
      "status": "answered_direct",
      "summary": "想确认研发平台部常规发版窗口时间。",
      "expected_items_json": ["常规发版窗口时间"],
      "reply_summary": "根据李华已标记可共享的记录，常规发版窗口为每周四 20:00 至 21:00（北京时间），需提前半天冻结配置。",
      "cited_note_ids_json": ["b2222222-2222-4222-8222-222222222222"],
      "owner_notified_at": "2026-12-27T03:05:00.000000Z",
      "voice_reminded_at": null,
      "version": 2,
      "created_at": "2026-12-27T03:00:00.000000Z",
      "updated_at": "2026-12-27T03:05:00.000000Z"
    }
  ],
  "wisp_guidance_notes": [
    {
      "guidance_id": "17777777-7777-4777-8777-777777777777",
      "employee_id": "f6666666-6666-4666-8666-666666666666",
      "topic": "发版冻结截止时间",
      "guidance_text": "下次自然停顿时顺口确认配置冻结的准确小时节点。",
      "source_summary": "依据近期发版窗口记录的补全线索",
      "status": "active",
      "expires_at": "2027-01-03T03:05:00.000000Z",
      "consumed_at": null,
      "version": 1,
      "created_at": "2026-12-27T03:10:00.000000Z",
      "updated_at": "2026-12-27T03:10:00.000000Z"
    }
  ]
}
```
