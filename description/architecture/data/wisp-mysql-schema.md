# 前台个人 Wisp MySQL 8.4 十一表数据契约

> **文档状态声明：** **本文件为设计契约，建表 DDL 随 `wisp-deploy/mysql/init/002-wisp-schema.sql` 与增量迁移 `wisp-deploy/mysql/migrations/` 维护。** 文中严格区分：
>
> - **已确认的事实与选型**：阶段一采用单公司独立部署，平面 2 关系型数据库已确认选用 **`MySQL 8.4 LTS`**（容器镜像 `mysql:8.4`），与 `agent-core[mysql]`（`asyncmy`、`schema_sql("mysql")` 创建的 5 张框架表）**同库分前缀共存**；业务侧固定设 **11 张 `wisp_*` 表**（`wisp_employees`、`wisp_artifacts`、`wisp_work_notes`、`wisp_relays`、`wisp_guidance_notes`、`wisp_employee_pins`、`wisp_events`、`wisp_event_items`、`wisp_event_edges`、`wisp_external_references`、`wisp_chat_turn_citations`，合计 **16 张表**），无 `wisp_tenants` 与冗余 `tenant_id`。
> - **待后续落地与确认项**：归档保留周期与定期备份频率均待运维负责人确认；Stage 3 本体建图（`ontology_builder`）仅允许读取 `status='done' AND version > ontology_synced_version` 的归档事件。

---

## 1. 单公司 MySQL 8.4 共库定位与表命名隔离

| 属性 | 说明 |
| --- | --- |
| **权威存储** | 单公司独立实例 **MySQL 8.4 LTS**（与 `agent-core` `MySQLStorage` 共库；使用分项 `MYSQL_*` 配置：`MYSQL_HOST` / `MYSQL_PORT=10306`（部署期容器内固定 `mysql:3306`）/ `MYSQL_DATABASE=wisp` / `MYSQL_USER=wisp` / `MYSQL_PASSWORD` / `MYSQL_CONNECT_TIMEOUT_SECONDS` / `MYSQL_OPERATION_TIMEOUT_SECONDS`） |
| **主键与唯一约束** | 员工表采用 `employee_id` 主键与 `auth_subject`/`wisp_tree_id` 唯一约束；其余单列业务表采用 `CHAR(36)` RFC 4122 v4 UUID 主键；`wisp_event_items` 采用 `(event_id, relay_id)` 复合主键；`wisp_work_notes` 设 `UNIQUE(employee_id, idempotency_key)`；`wisp_guidance_notes` 设 `UNIQUE(employee_id, idempotency_key)`；`wisp_events` 设 `UNIQUE(creation_idempotency_key)` |
| **所属主体与可见范围** | 单公司部署无 `wisp_tenants` 与 `tenant_id`；前台唯一隔离键为服务端可信会话注入的 `owner_employee_id`（表列 `employee_id`，协同表为 `from_employee_id` / `to_employee_id`）；后台全域挖掘与事件台账由专用只读/事件仓储承担，绝不放松前台单员工接口隔离 |
| **保留周期与备份** | `wisp_work_notes` 采用 `withdrawn_at` 逻辑撤回（不物理抹除）；`wisp_artifacts` 删除时先写 `withdrawn_at` 墓碑并物理 `unlink` 磁盘文件（删除后本人/同事/后台均不可再读且不出现在列表）；`wisp_employees` 采用 `status` 停用（`inactive \| suspended`）；`wisp_relays` 采用 `status='closed'` 终结归档；`wisp_guidance_notes` 采用 5 状态机（`pending \| in_progress \| done \| failed \| expired`）与自动巡检过期收口；`wisp_events` 采用 `status='done' \| 'merged'` 归档合并；具体保留周期与备份频率待运维负责人确认 |

### 1.1 与 `agent-core` 5 张框架表共库零冲突核对

依据 `agent-core/src/agent_core/adapters/schema/mysql.sql`，`schema_sql("mysql")` 自动创建以下 **5 张框架表**；11 张业务表统一使用 `wisp_` 前缀，与框架表**零表名冲突**（共 **16 张表**）：

| 归属 | 表名 | 职责定位 | 首版运行态说明 |
| --- | --- | --- | --- |
| `agent-core` 框架表 | `records` | 会话任务、队列、工作区与对话原文轨迹 | **兜底原始交互留痕**（首版不另建 `wisp_raw_interactions`） |
| `agent-core` 框架表 | `spaces` | 内置向量空间元信息 | 启用 `hy-memory` 时无内置空间写入 |
| `agent-core` 框架表 | `memory` | 内置任务树向量记忆表 | 关闭内置记忆且 `Models.embedding=None` 时**零写入** |
| `agent-core` 框架表 | `file_notes` | 内置文件笔记索引表 | 首版原件元数据权威在 `wisp_artifacts` |
| `agent-core` 框架表 | `agent_core_schema` | 框架 Schema 版本标记表 | 由 `agent-core` 内部维护 |
| `wisp-be` 业务表 | `wisp_employees` | 单公司员工花名册、Wisp 映射与语音免打扰态 | 本契约定义 |
| `wisp-be` 业务表 | `wisp_artifacts` | 上传原件元数据、可见性（隐藏/公开）状态与标准 PDF 渲染件元信息 | 本契约定义（原件与渲染件本体存平面 3；增量迁移 `004`、`010-artifact-rendered-pdf.sql`） |
| `wisp-be` 业务表 | `wisp_work_notes` | 员工可控可见性、可纠偏/撤回的工作笔记元数据索引（Markdown 正文存平面 3） | 本契约定义（增量迁移 `005`、`009-work-notes-filesystem.sql`） |
| `wisp-be` 业务表 | `wisp_relays` | 跨 Wisp 异步协同流水、状态机与单次提醒标记 | 本契约定义 |
| `wisp-be` 业务表 | `wisp_guidance_notes` | Guidance Box 任务箱：5 状态机、优先级、去重键、提醒冷却巡检与静默回写（支持关联事件与幂等键） | 本契约定义（增量迁移 `002`、`007-guidance-box.sql`） |
| `wisp-be` 业务表 | `wisp_employee_pins` | 6 位纯数字登录 PIN 码 HMAC-SHA256 摘要（支持一次性与过期） | 本契约定义（增量迁移 `001-add-employee-pins.sql`） |
| `wisp-be` 业务表 | `wisp_events` | Day-1 交互链暂存与归档事件台账（Stage 3 写图唯一入口） | 本契约定义（增量迁移 `002-add-events-and-guidance-event-link.sql`） |
| `wisp-be` 业务表 | `wisp_event_items` | 事件与 `wisp_relays` 软认领关联表（支持多归属与合并溯源） | 本契约定义（增量迁移 `002-add-events-and-guidance-event-link.sql`） |
| `wisp-be` 业务表 | `wisp_event_edges` | 事件因果有向无环图（DAG）显式边表（支撑分支、回传、合流与口头转交凭据） | 本契约定义（增量迁移 `003-add-event-edges.sql`） |
| `wisp-be` 业务表 | `wisp_external_references` | 他人引用专区轻量指针表（方案 1 刷新实时关联源表过滤，零正文/标题副本） | 本契约定义（增量迁移 `005-citations-and-public-notes.sql`） |
| `wisp-be` 业务表 | `wisp_chat_turn_citations` | 对话轮次三类引用轻量指针表（`GET /chat/tree` 实时鉴权回显，零正文/标题快照） | 本契约定义（增量迁移 `005-citations-and-public-notes.sql`） |

### 1.2 首版显式省略的表说明

- **不建 `wisp_tenants`（亦无冗余 `tenant_id`）**：阶段一为单公司独立部署，公司级策略收口至应用配置与 `.env`；若未来拓展多租户 SaaS 再独立规划迁移。
- **不建 `wisp_raw_interactions`**：原始文字与语音转写交互轨迹直接由 `agent-core` `MySQLStorage` 的 `records` 表统一留痕，避免双份写入漂移。
- **不建 `wisp_audit_logs`**：首版由 `wisp_work_notes` 纠偏链/`withdrawn_at`、`wisp_artifacts` 隔离/撤回时间戳、`wisp_relays` 全生命周期流转字段与 `agent-core` 私有审计兜底；后续若有合规独立审计仓库需求再按增量演进。

---

## 2. 十一张 `wisp_*` 业务表精确定义与 MySQL 8.4 基线 DDL

> **MySQL 8.4 DDL 铁律：**
>
> 1. 所有业务表统一使用 `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`；UUID 与标识键列显式使用 `COLLATE utf8mb4_bin` 以保证精确区分大小写比较与索引一致。
> 2. 所有时间字段统一使用 `DATETIME(6)` 存储 **UTC 时间**；MySQL 连接会话必须强制设置 `time_zone = '+00:00'`（UTC）以确保 `CURRENT_TIMESTAMP(6)` 严格输出 UTC，且应用 SQL 中显式时间赋值统一使用 `UTC_TIMESTAMP(6)`（禁止混用 `NOW(6)` 或本地时区）。
> 3. **MySQL 8 中 `JSON` 列严禁声明字面默认值（例如禁止写 `DEFAULT '[]'` 或 `DEFAULT '{}'`）**；本契约全部 `JSON NOT NULL` 列均省略 SQL 默认值，由应用层在写入时显式校验并传入合法 JSON 数组（如 `[]`）。
> 4. 可执行空卷初始化 SQL 统一沉淀于 `wisp-deploy/mysql/init/002-wisp-schema.sql`，与本文 DDL 及 `app/infrastructure/mysql.py` 中的声明式 16 表基线常量（`WISP_SCHEMA_DDL_STATEMENTS` / `get_all_baseline_ddl_statements()`，仅作契约核对、启动时不自动建表或迁移）保持逐字及索引序一致。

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

### 2.2 `wisp_artifacts`（上传原件元数据与透明度控制）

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
| `visibility` | `VARCHAR(16)` | 否 | `'private'` | 上传/本人切换 | 控制字段 | 原件透明度：`private`（默认隐藏，仅本人与后台只读分析可见，禁外泄）\| `shareable`（公开，全公司可检索、查看与引用） |
| `render_status` | `VARCHAR(24)` | 否 | `'skipped'` | 自动转换管线 | 控制字段 | 标准 PDF 渲染件状态：`skipped \| pending \| ready \| unsupported \| failed`；不影响原件主权与下载 |
| `rendered_storage_uri` | `VARCHAR(512)` | 是 | `NULL` | 自动转换管线 | 敏感内部标识 | 平面 3 标准渲染 PDF 存储定位 URI（`DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`）；严禁暴露给模型，删除原件时同步物理 `unlink` |
| `rendered_mime_type` | `VARCHAR(128)` | 是 | `NULL` | 自动转换管线 | 业务字段 | 渲染件实测 MIME 类型（成功态为 `application/pdf`） |
| `rendered_size_bytes` | `BIGINT UNSIGNED` | 是 | `NULL` | 自动转换管线 | 业务字段 | 渲染件 PDF 字节大小 |
| `rendered_sha256` | `CHAR(64)`（`utf8mb4_bin`） | 是 | `NULL` | 服务端计算 | 内部控制 | 渲染件 PDF 小写十六进制 SHA-256 摘要，用于完整性校验 |
| `rendered_page_count` | `INT UNSIGNED` | 是 | `NULL` | 服务端解析 | 业务字段 | 渲染件 PDF 总页数，供 `view_artifact_pdf` 与状态提示使用 |
| `render_workflow_id` | `VARCHAR(128)`（`utf8mb4_bin`） | 是 | `NULL` | `artisan_conch` | 内部溯源 | 异步转换接续键（`continuation_id`）；严禁暴露给模型 |
| `render_gap_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 是 | `NULL` | `artisan_conch` | 内部溯源 | MCP 判定格式不支持或触发转换缺口记账时持久化回填的能力缺口 ID，用于溯源统计 |
| `render_error_code` | `VARCHAR(64)`（`utf8mb4_bin`） | 是 | `NULL` | 自动转换管线 | 内部控制 | `unsupported` / `failed` 时的脱敏错误码 |
| `rendered_at` | `DATETIME(6)` | 是 | `NULL` | 自动转换管线 | 业务时间 | 渲染件成功落盘或终态落账时间（UTC） |
| `withdrawn_at` | `DATETIME(6)` | 是 | `NULL` | 本人删除 | 控制字段 | 删除墓碑时间（UTC）；删除时同步物理 `unlink` 原件与渲染件磁盘文件并置此字段，非空后本人/同事/后台均不可再读且不出现在列表 |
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.3 `wisp_work_notes`（个人工作笔记文件系统元数据索引与方案 A 共享池）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `note_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键；供 `cited_note_ids` 与纠偏链引用 |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端会话 | 内部标识 | 归属主人 ID，强制隔离键 |
| `source_task_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 是 | `NULL` | 宿主上下文 | 内部溯源 | 关联 `agent-core` 任务 ID；严禁回灌模型 |
| `source_message_id` | `VARCHAR(128)`（`utf8mb4_bin`） | 是 | `NULL` | 宿主上下文 | 内部溯源 | 关联本轮原始交互消息 ID；严禁回灌模型 |
| `idempotency_key` | `VARCHAR(128)`（`utf8mb4_bin`） | 否 | 无 | 工具入参或宿主摘要 | 内部控制 | 与 `employee_id` 构成唯一键防重复落账 |
| `category` | `VARCHAR(64)` | 否 | 无 | 工具入参 | 业务字段 | 笔记类别（如 `fact \| process \| knowhow \| decision \| todo \| other`） |
| `relative_path` | `VARCHAR(512)` | 否 | 无 | 工具入参/迁移回填 | 业务字段 | 员工笔记根目录下的规范相对 Markdown 路径（存量迁移回填 `legacy/<note_id>.md`） |
| `active_path` | `VARCHAR(512)`（`STORED` 生成列） | 是 | `IF(withdrawn_at IS NULL, relative_path, NULL)` | 数据库生成列 | 内部控制 | 仅未撤回记录非空；与 `employee_id` 构成 `UNIQUE KEY uq_work_notes_emp_active_path` 防止活跃路径冲突，撤回后允许同名路径新建 |
| `title` | `VARCHAR(200)` | 否 | `''` | 工具入参/元数据提取 | 业务字段 | 笔记标题（≤200 字符） |
| `description` | `VARCHAR(500)` | 否 | `''` | 工具入参/元数据提取 | 业务字段 | 笔记摘要说明（≤500 字符） |
| `sha256` | `CHAR(64)`（`utf8mb4_bin`） | 否 | `''` | 服务端计算 | 内部控制 | 文件 UTF-8 正文小写十六进制 SHA-256 摘要，用于完整性校验 |
| `size_bytes` | `BIGINT UNSIGNED` | 否 | `0` | 服务端统计 | 业务字段 | 文件 UTF-8 字节大小（受 `WISP_WORK_NOTE_MAX_BYTES` 约束） |
| `line_count` | `INT UNSIGNED` | 否 | `0` | 服务端统计 | 业务字段 | 文件总行数（空文件为 `0`） |
| `tags_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 工具入参 | 业务字段 | 自由标签字符串数组 |
| `visibility` | `VARCHAR(32)` | 否 | `'private'` | 工具/前端轻开关 | 控制字段 | 可见性：`private \| shareable`，默认保守 `private` |
| `supersedes_note_id` | `CHAR(36)`（`utf8mb4_bin`） | 是 | `NULL` | 历史纠偏链兼容 | 内部控制 | 纠偏链指针，指向被替代的旧 `note_id` |
| `withdrawn_at` | `DATETIME(6)` | 是 | `NULL` | `manage_work_note`/前端 | 控制字段 | 逻辑撤回时间（UTC）；非空立即退出召回与共享并释放 `active_path` |
| `version` | `INT` | 否 | `1` | 服务端 | 内部控制 | 乐观锁版本号，覆盖正文修订、可见性切换与撤回 |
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
| `cited_note_ids_json` | `JSON` | 否 | **无（应用写入 `[]`）** | `resolve_relay` | 控制字段 | 引用的本人 `wisp_work_notes.note_id` UUID 数组；直答时与 `cited_artifact_ids_json` **至少一项非空** |
| `cited_artifact_ids_json` | `JSON` | 是 | `NULL`（应用固定写入 `[]`） | `send_wisp_message` / `resolve_relay` | 控制字段 | 引荐的本人公开原件 `wisp_artifacts.artifact_id` UUID 数组；旧行由 `004` 迁移回填 `JSON_ARRAY()` |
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.5 `wisp_guidance_notes`（Guidance Box 任务箱）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `guidance_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键；严禁暴露给模型 |
| `employee_id` | `VARCHAR(128)`（`utf8mb4_bin`） | 否 | 无 | 写入方/可信归属 | 内部标识 | 归属员工 ID，纳入 `idx_wisp_guidance_employee_status_expires`、`idx_wisp_guidance_box_inject`、`idx_wisp_guidance_dedup` |
| `topic` | `VARCHAR(128)` | 否 | 无 | 后台写入工具 | 业务字段 | 简短提示主题，经脱敏后注入原生 `<system-guidence>` |
| `guidance_text` | `TEXT` | 否 | 无 | 后台写入工具 | 业务内容 | 希望前台在合适时机顺口问一句或提醒的脱敏短提示 |
| `source_summary` | `VARCHAR(500)` | 是 | `NULL` | 后台写入工具 | 内部溯源 | 来源摘要说明（不进模型前缀） |
| `source_event_id` | `CHAR(36)`（`utf8mb4_bin`） | 是 | `NULL` | 冻结分身/后台事件工具 | 内部溯源 | 关联来源 `wisp_events.event_id`（UUID v4）；严禁暴露给前台模型 |
| `idempotency_key` | `VARCHAR(128)`（`utf8mb4_bin`） | 是 | `NULL` | 写入方/Temporal Activity | 内部控制 | 与 `employee_id` 构成 `UNIQUE KEY uk_wisp_guidance_idem`，命中时幂等返回既有记录且不受 `max_active` 阻断 |
| `status` | `VARCHAR(32)` | 否 | `'pending'` | 状态机 | 业务字段 | 5 态：`pending \| in_progress \| done \| failed \| expired` |
| `expires_at` | `DATETIME(6)` | 是 | `NULL` | 写入策略 | 控制字段 | 过期时间（UTC）；非空且已过期则自动收口为 `expired` 不再注入 |
| `consumed_at` | `DATETIME(6)` | 是 | `NULL` | 终态回写 | 控制字段 | 流转为 `done` 或 `failed` 的时间（UTC），供根/叶活动探测 |
| `producer_agent` | `VARCHAR(64)` | 否 | `'frozen_avatar'` | 写入工具 | 内部溯源 | 生产者标识（如 `frozen_avatar` / `relay_miner` / `background_agent`） |
| `priority` | `TINYINT` | 否 | `50` | 写入策略 | 控制字段 | 优先级 `0..100`（越大越先注入） |
| `dedup_key` | `VARCHAR(128)`（`utf8mb4_bin`） | 是 | `NULL` | 写入策略 | 内部控制 | 开放态（`pending`/`in_progress`）软去重键；关单后可按同键重建 |
| `remind_interval_hours` | `INT` | 否 | `12` | 写入策略 | 控制字段 | 两次提醒冷却间隔小时数（`1..720`） |
| `max_reminders` | `INT` | 否 | `3` | 写入策略 | 控制字段 | 最大提醒次数上限（`1..20`） |
| `remind_count` | `INT` | 否 | `0` | 注入认领 | 控制字段 | 实际已注入提醒次数（仅 `source="user"` 递增） |
| `next_remind_at` | `DATETIME(6)` | 是 | `NULL` | 调度状态机 | 控制字段 | 下次允许注入时间（UTC）；终态/过期置 `NULL` |
| `last_reminded_at` | `DATETIME(6)` | 是 | `NULL` | 注入认领 | 控制字段 | 最近一次注入时间（UTC） |
| `last_wisp_updated_at` | `DATETIME(6)` | 是 | `NULL` | 前台回写 | 控制字段 | 最近一次 `update_guidance_note` 回写时间（UTC），供根/叶活跃水位探测 |
| `progress_notes_json` | `JSON` | 是 | `NULL` | 前台回写 | 脱敏轨迹 | 应用层固定写入 JSON 数组（最多保留最新 20 条 `{at, status, note}`） |
| `resolution_summary` | `TEXT` | 是 | `NULL` | 前台回写 | 脱敏结论 | 最新一次 Wisp 回写的进展、结论或未完成原因 |
| `version` | `INT` | 否 | `1` | 服务端 | 内部控制 | 乐观锁版本号，防止并发回写/注入覆盖 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_guidance_notes (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.6 `wisp_employee_pins`（6 位纯数字登录 PIN 摘要）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `pin_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键 |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 管理员/CLI | 内部标识 | 归属员工 ID，纳入复合索引 `idx_wisp_employee_pins_emp` |
| `pin_hash` | `CHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端 HMAC | 敏感凭据摘要 | **UNIQUE**；存 `HMAC-SHA256(AUTH_SECRET_KEY, "wisp-pin:v1:" + pin)`，严禁存明文 |
| `one_time` | `TINYINT(1)` | 否 | `0` | 管理员/CLI | 控制字段 | `1` 表示一次性 PIN，首次成功登录事务内原子核销 |
| `expires_at` | `DATETIME(6)` | 是 | `NULL` | 管理员/CLI | 控制字段 | 过期时间（UTC）；非空且 `<= UTC_TIMESTAMP(6)` 时失效 |
| `used_at` | `DATETIME(6)` | 是 | `NULL` | 登录核销 | 控制字段 | `one_time=1` 成功使用时间（UTC） |
| `revoked_at` | `DATETIME(6)` | 是 | `NULL` | 轮换/吊销 | 控制字段 | 主动吊销时间（UTC）；非空即刻失效 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)` | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_employee_pins (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.7 `wisp_events`（Day-1 交互链暂存与归档事件台账）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `event_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 服务端生成 UUID v4 | 服务端 | 内部标识 | 主键 |
| `title` | `VARCHAR(200)` | 否 | 无 | 后台挖掘/合并 | 业务字段 | 事件标题 |
| `status` | `VARCHAR(32)` | 否 | `'open'` | 状态机 | 控制字段 | 4 态：`open \| awaiting_closure \| done \| merged`；仅 `done` 可进入 Stage 3 入图候选 |
| `merged_into_event_id` | `CHAR(36)`（`utf8mb4_bin`） | 是 | `NULL` | 合并操作 | 内部关联键 | 仅 `status='merged'` 时指向目标 `event_id` |
| `summary` | `TEXT` | 否 | 无 | 后台挖掘/核实 | 业务内容 | 事件脱敏摘要 |
| `participant_ids_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 服务端计算 | 内部标识集合 | 参与员工 ID 数组（去重保序） |
| `root_employee_ids_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 服务端计算 | 内部标识集合 | 链条根节点员工 ID 数组（由最早 `root_seed` 发起方算出） |
| `leaf_employee_ids_json` | `JSON` | 否 | **无（应用写入 `[]`）** | 服务端计算 | 内部标识集合 | 链条当前叶节点员工 ID 数组（随续接/合并动态重算） |
| `stage2_status` | `VARCHAR(32)` | 否 | `'pending'` | 后台挖掘 | 控制字段 | 2 阶段深挖状态：`pending \| skipped \| completed \| needs_followup` |
| `stage2_findings_json` | `JSON` | 否 | **无（应用写入 `{}`）** | 后台深挖 | 脱敏结构化数据 | 仅允许白名单 5 键（`participants`、`bottlenecks`、`evidence_refs`、`open_questions`、`followup_guidance_ids`）：`bottlenecks[*].category` 限 10 值受控枚举（含兼容 `"dep"`）；`participants[*].employee_id` 与非空 `bottlenecks[*].employee_id` 须通过系统真实员工表精确白名单核验；`evidence_refs` 每项仅允许 `work_note_id` 或 `artifact_id` 之一（合法 UUID v4）及可选短注记 `note`/`summary`（交互关联已在 `wisp_event_items` 维护，拒绝 `relay_id`/`kind`/`ref_id`/`content_chunk` 等额外字段）；最终写入前须经全字段递归 `SealedTextGuard` 脱敏守卫 |
| `closure_check_json` | `JSON` | 否 | **无（应用写入 `{}`）** | 结案核实 | 控制字段 | 记录 `last_checked_at`、`root_leaf_activity_watermark`、`next_check_after`、各方结论与核实小纸条 ID |
| `closed_at` | `DATETIME(6)` | 是 | `NULL` | 结案流转 | 业务时间 | 仅流转为 `done` 归档时写入（UTC） |
| `creation_idempotency_key` | `VARCHAR(128)`（`utf8mb4_bin`） | 是 | `NULL` | 后台/Temporal Activity | 内部控制 | **UNIQUE**（多 `NULL` 兼容）；按 `run_id:seed_relay_id` 等键防重试重复创建 |
| `ontology_synced_version` | `INT` | 否 | `0` | Stage 3 消费端 | 控制字段 | 增量同步水位线；查询严格限定 `status='done' AND version > ontology_synced_version` |
| `first_relay_at` | `DATETIME(6)` | 是 | `NULL` | 服务端计算 | 业务时间 | 事件内最早交互时间（UTC） |
| `last_relay_at` | `DATETIME(6)` | 是 | `NULL` | 服务端计算 | 业务时间 | 事件内最晚交互时间（UTC） |
| `version` | `INT` | 否 | `1` | 服务端 | 内部控制 | 乐观锁版本号 |
| `created_at` | `DATETIME(6)` | 否 | 无（应用写入 UTC） | 服务端 | 公开业务字段 | 创建时间（UTC） |
| `updated_at` | `DATETIME(6)` | 否 | 无（应用写入 UTC） | 服务端 | 公开业务字段 | 更新时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_events (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.8 `wisp_event_items`（事件与交互软认领关联表）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `event_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 后台挖掘/合并 | 内部标识 | 复合主键第 1 列，关联 `wisp_events.event_id` |
| `relay_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 后台挖掘/合并 | 内部标识 | 复合主键第 2 列，关联 `wisp_relays.relay_id`；支持多归属与合并溯源 |
| `role_in_event` | `VARCHAR(32)` | 否 | `'intermediate'` | 后台挖掘 | 控制字段 | 角色：`root_seed \| intermediate \| leaf \| branch \| merge_join \| followup` |
| `hop_order` | `INT` | 否 | `0` | 后台挖掘 | 控制字段 | 事件内跳数顺序，辅助程序精确计算根/叶员工 |
| `claimed_by_run_id` | `VARCHAR(64)` | 是 | `NULL` | 后台任务 | 内部溯源 | 软认领运行 ID |
| `claimed_at` | `DATETIME(6)` | 否 | 无（应用写入 UTC） | 服务端 | 公开业务字段 | 认领时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_event_items (
    event_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    relay_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    role_in_event VARCHAR(32) NOT NULL DEFAULT 'intermediate',
    hop_order INT NOT NULL DEFAULT 0,
    claimed_by_run_id VARCHAR(64) NULL,
    claimed_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id, relay_id),
    INDEX idx_wisp_event_items_relay (relay_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.9 `wisp_event_edges`（事件因果有向无环图显式边表）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `event_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 后台挖掘/合并 | 内部标识 | 复合主键第 1 列，关联 `wisp_events.event_id` |
| `parent_relay_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 后台挖掘/合并 | 内部标识 | 复合主键第 2 列，上游父交互 ID；配合 `idx_wisp_event_edges_parent` 查询出边 |
| `child_relay_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 后台挖掘/合并 | 内部标识 | 复合主键第 3 列，下游子交互 ID；配合 `idx_wisp_event_edges_child` 查询入边 |
| `edge_type` | `VARCHAR(32)` | 否 | `'continue'` | 后台挖掘/硬贴 | 控制字段 | 受控 5 值枚举：`continue \| branch \| reply_back \| merge_join \| indirect_handoff` |
| `link_basis` | `VARCHAR(32)` | 否 | `'llm_inferred'` | 服务端校验 | 控制字段 | 受控 5 值枚举：`explicit_parent_id \| same_correlation \| llm_inferred \| work_note_backed \| legacy_backfill` |
| `evidence_note_id` | `CHAR(36)`（`utf8mb4_bin`） | 是 | `NULL` | 后台挖掘 | 内部标识 | 仅 `indirect_handoff` 允许且必填真实未撤回工作笔记 UUID v4 |
| `reason` | `VARCHAR(200)` | 否 | `''` | 后台挖掘 | 脱敏短注记 | 脱敏因果理由（`<=200` 字符，禁含原件或笔记原文） |
| `claimed_by_run_id` | `VARCHAR(64)` | 是 | `NULL` | 后台任务 | 内部溯源 | 建边运行 ID |
| `created_at` | `DATETIME(6)` | 否 | 无（应用写入 UTC） | 服务端 | 公开业务字段 | 建边时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_event_edges (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.10 `wisp_external_references`（他人引用专区轻量指针表）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端会话 | 内部标识 | 复合主键第 1 列；专区所属员工 ID |
| `ref_type` | `VARCHAR(16)`（`utf8mb4_bin`） | 否 | 无 | 服务端写入 | 控制字段 | 复合主键第 2 列；仅允许 `'artifact' \| 'work_note' \| 'relay'` |
| `ref_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 服务端校验 | 内部标识 | 复合主键第 3 列；目标原件/笔记/协同 UUID v4，**严禁保存任何正文或标题** |
| `source` | `VARCHAR(32)` | 否 | `'viewed'` | 服务端写入 | 控制字段 | 最近引用来源：`'viewed' \| 'chat_cited' \| 'relay_received'` |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 业务时间 | 首次记入时间（UTC，重复更新时保留） |
| `last_referenced_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 业务时间 | 最近查看/引用/收到时间（UTC），配合 `idx_wisp_ext_refs_owner_time` 倒序查询 |

```sql
CREATE TABLE IF NOT EXISTS wisp_external_references (
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    ref_type VARCHAR(16) COLLATE utf8mb4_bin NOT NULL,
    ref_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    source VARCHAR(32) NOT NULL DEFAULT 'viewed',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_referenced_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (employee_id, ref_type, ref_id),
    KEY idx_wisp_ext_refs_owner_time (employee_id, ref_type, last_referenced_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 2.11 `wisp_chat_turn_citations`（历史对话轮次引用轻量指针表）

| 字段名 | 类型与约束 | 可空 | 默认值 | 来源 | 敏感等级 | 索引用途与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `employee_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | 服务端会话 | 内部标识 | 复合主键第 1 列；会话所属员工 ID |
| `task_id` | `VARCHAR(64)`（`utf8mb4_bin`） | 否 | 无 | `agent-core` 任务 ID | 内部标识 | 复合主键第 2 列；对应 `GET /chat/tree` 节点 `id` |
| `ref_type` | `VARCHAR(16)`（`utf8mb4_bin`） | 否 | 无 | 服务端写入 | 控制字段 | 复合主键第 3 列；仅允许 `'artifact' \| 'work_note' \| 'relay'` |
| `ref_id` | `CHAR(36)`（`utf8mb4_bin`） | 否 | 无 | 服务端校验 | 内部标识 | 复合主键第 4 列；目标 UUID v4，**严禁保存任何正文或标题快照** |
| `position` | `INT` | 否 | `0` | 服务端写入 | 展示顺序 | 本轮去重保序递增索引，配合 `idx_wisp_turn_citations_owner_task` 顺序回显 |
| `created_at` | `DATETIME(6)` | 否 | `CURRENT_TIMESTAMP(6)` | 服务端 | 业务时间 | 写入时间（UTC） |

```sql
CREATE TABLE IF NOT EXISTS wisp_chat_turn_citations (
    employee_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    task_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    ref_type VARCHAR(16) COLLATE utf8mb4_bin NOT NULL,
    ref_id CHAR(36) COLLATE utf8mb4_bin NOT NULL,
    position INT NOT NULL DEFAULT 0,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (employee_id, task_id, ref_type, ref_id),
    KEY idx_wisp_turn_citations_owner_task (employee_id, task_id, position)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

---

## 3. 状态机、乐观锁并发、逻辑撤回与 `cited_note_ids` 门禁校验

### 3.1 `wisp_work_notes` 纠偏链与逻辑撤回

- **纠偏（`correct`）**：单事务内写入一条携带 `supersedes_note_id = 旧 note_id` 的新记录，同时将旧记录标记 `withdrawn_at = UTC_TIMESTAMP(6)`、`version = version + 1`；历史记录永不物理删除。
- **撤回（`withdraw`）**：条件更新 `WHERE note_id = ? AND employee_id = ? AND version = ? AND withdrawn_at IS NULL`；若 `withdrawn_at` 已非空，直接幂等返回 `no_change=true`。撤回生效后立即退出 `recall_my_context` 与 `cited_note_ids` 可用池。
- **写入幂等**：重复触发相同 `(employee_id, idempotency_key)` 时捕获唯一键冲突并回查已有记录，不产生重复笔记。

### 3.2 `wisp_artifacts` 透明度切换与删除状态机（已废除审批流）

| 当前状态 | 触发动作 | 目标状态 | 进入条件与隔离边界 | 并发约束 |
| --- | --- | --- | --- | --- |
| 新上传 | 宿主自动落盘登记 | `private`（或上传指定 `shareable`） | 默认 `visibility='private'`、`sensitivity_level='unclassified'`；隐藏原件严禁被同事检索、读取或引用 | 唯一 UUID 主键 |
| `private` | 本人 `PATCH /artifacts/{id}/visibility` | `shareable` | 仅归属本人且未删除；切换后纳入全公司公开文件检索、跨同事只读预览与协同引荐 | `WHERE artifact_id = ? AND employee_id = ? AND withdrawn_at IS NULL` |
| `shareable` | 本人 `PATCH /artifacts/{id}/visibility` | `private` | 仅归属本人且未删除；切回后同事立即不可检索不可读（HTTP `404` / 工具 `artifact_not_found`） | 同上 |
| 任意未删除态 | 本人 `DELETE /artifacts/{id}` | 维持墓碑 `withdrawn_at` 非空 + 物理 `unlink` | 先事务提交置 `withdrawn_at = UTC_TIMESTAMP(6)`，再同步物理删除原件与渲染件磁盘文件（`missing_ok=True`）；删除后本人、同事与后台均彻底不可再读且不再出现在列表 | 重复删除幂等返回 `no_change=true` |

### 3.3 `wisp_relays` 五态迁移表

| 当前状态 | 触发动作 | 目标状态 | 进入条件与原子写入范围 | 并发与幂等约束 |
| --- | --- | --- | --- | --- |
| 新建（`ask \| handoff`） | `send_wisp_message` | `waiting_reply` | 必须 `no_reply_needed=0`；校验目标在职、`hop_count <= WISP_MAX_HOPS`（续聊须核验父记录同 `correlation_id`、主人属参与方且非待回复父记录接收方）；写流水并投递信箱 | 防重指纹校验 |
| 新建（`notify`） | `send_wisp_message` | `closed` | 必须 `no_reply_needed=1`（`ask \| handoff \| notify` 与 `no_reply_needed` 非法组合返回 `correctable`）；无需回复直达终态 | 同上 |
| `waiting_reply` | `resolve_relay(reply_direct)` | `answered_direct` | **唯一回复门禁**：同事务锁目标行并按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 锁校验 `cited_note_ids` 与 `cited_artifact_ids`（见 §3.4，至少一项非空）；写 `reply_summary`、`cited_note_ids_json`、`cited_artifact_ids_json`、`owner_notified_at`，提交成功后投递 `intent='reply'` 异步回执 | `WHERE relay_id = ? AND to_employee_id = ? AND status = 'waiting_reply' AND version = ?` |
| `waiting_reply` | `resolve_relay(request_owner_review)` | `pending_owner_review` | 无法满足直答条件时转交主人确认，不发外发回复 | `WHERE relay_id = ? AND to_employee_id = ? AND status = 'waiting_reply' AND version = ?` |
| `pending_owner_review` | `resolve_relay(reply_after_confirm)` | `answered_confirmed` | 经主人明确确认后写 `reply_summary`（可选 `cited_note_ids_json`），提交成功后投递 `intent='reply'` 异步回执 | `WHERE relay_id = ? AND to_employee_id = ? AND status = 'pending_owner_review' AND version = ?` |
| `waiting_reply` / `pending_owner_review` / `answered_direct` / `answered_confirmed` | `resolve_relay(close)` | `closed` | **唯一关闭门禁**：显式终结会话并按需投递 `intent='close'` 异步回执；已在 `closed` 时幂等返回 `no_change=true` | `WHERE relay_id = ? AND version = ?`（涉收发双方鉴权） |

- **可串行化单次语音抢占协议（严禁对 `correlation_id` 整列加 `UNIQUE` 约束，保留多跳能力）**：发起主动语音提醒前，在 **InnoDB 同一事务**内执行：
  1. 锁定同 `correlation_id` 链中唯一稳定的根记录：`SELECT relay_id FROM wisp_relays WHERE correlation_id = ? AND parent_relay_id IS NULL ORDER BY created_at ASC, relay_id ASC LIMIT 1 FOR UPDATE`，将同链多行及后续新增跳行的并发抢占严格串行化；
  2. 同事务使用当前读复核整链未提醒：`SELECT COUNT(*) FROM wisp_relays WHERE correlation_id = ? AND voice_reminded_at IS NOT NULL FOR UPDATE` 必须等于 `0`；同时以当前读锁定目标行，核验可信归属 `to_employee_id = owner_employee_id`、`status = 'pending_owner_review'`、`voice_reminded_at IS NULL` 且 `version = expected_version`；
  3. 同步复核公司开关 `WISP_VOICE_PROACTIVE_ENABLED = true`、`wisp_employees.voice_dnd = 0`（且 `status = 'active'`），以及语音在线且非 VAD 活跃、非播报中、已过 `WISP_VOICE_COOLDOWN_SECONDS` 冷却窗；
  4. 全部通过后仅更新目标单行并递增版本：`UPDATE wisp_relays SET voice_reminded_at = UTC_TIMESTAMP(6), version = version + 1 WHERE relay_id = ? AND correlation_id = ? AND to_employee_id = ? AND status = 'pending_owner_review' AND voice_reminded_at IS NULL AND version = ?`，确认受影响行数 `= 1` 并 `COMMIT`；
  5. **仅事务提交且影响行数 `= 1` 的唯一赢家播报** 1～2 句短问讯；抢占失败、已有标记、版本/状态变化或门禁失效一律回滚保持静默（仅留小红点与卡片）。因 VAD/播报/冷却窗静默等待后再次唤醒时，必须重新走完上述前置检查与抢占协议。

### 3.4 方案 A `cited_note_ids` 与 `cited_artifact_ids` 服务端串行化强校验门禁

当 `resolve_relay` 以 `action='reply_direct'` 调用时，**仅靠提示词与普通 `COUNT(*)` 快照读不足以防止并发撤回/隐藏/删除窗口泄密**，服务端必须在**同一 InnoDB 事务**内按以下锁顺序执行强校验：

1. 将 `cited_note_ids` 与 `cited_artifact_ids` 分别去重、校验为合法 UUID v4 列表并按升序排序；两者**至少一项非空**（均为空立即拒绝）；
2. 先锁定目标 `wisp_relays` 行：`SELECT ... FROM wisp_relays WHERE relay_id = ? FOR UPDATE`，核验 `to_employee_id = owner_employee_id`、`status = 'waiting_reply'`、`version = expected_version`；
3. 若 `cited_note_ids` 非空，对引用笔记加锁当前读并持锁至 `COMMIT`：`SELECT note_id, visibility, withdrawn_at FROM wisp_work_notes WHERE employee_id = ? AND note_id IN (...) ORDER BY note_id ASC FOR SHARE`，校验全部存在、归属本人且 `visibility = 'shareable' AND withdrawn_at IS NULL`；
4. 若 `cited_artifact_ids` 非空，对引用原件加锁当前读并持锁至 `COMMIT`：`SELECT artifact_id, employee_id, visibility, withdrawn_at FROM wisp_artifacts WHERE artifact_id IN (...) ORDER BY artifact_id ASC FOR SHARE`，校验全部存在、`employee_id = owner_employee_id`、`visibility = 'shareable'` 且 `withdrawn_at IS NULL`；
5. 若任一条件不满足，**立即回滚并拒绝请求**（返回 `correctable`，不泄露明细给发起方），**严禁写入 `answered_direct` 或向信箱发送任何消息**；仅在同事务更新 `wisp_relays`（同时写 `cited_note_ids_json` 与 `cited_artifact_ids_json`）并 `COMMIT` 成功后，才触发 `intent='reply'` 出站信箱投递。`send_wisp_message` 与 `resolve_relay(reply_after_confirm)` 携带 `cited_artifact_ids` 时同样在事务内执行第 4 步强校验。

### 3.5 `wisp_guidance_notes` 五状态机、冷却限流与自动巡检

| 当前状态 | 触发动作 | 目标状态 | 进入条件与原子写入范围 | 并发与幂等约束 |
| --- | --- | --- | --- | --- |
| 新写入 | `leave_note`（后台/冻结分身/矿工工具） | `pending` | 先锁员工主键行；命中 `idempotency_key` 或开放态未过期 `dedup_key` 直接幂等返回；清扫已过期/耗尽开放项后校验不超过 `WISP_GUIDANCE_MAX_ACTIVE`（默认 `5`）；写入 `next_remind_at`（默认立即可提醒）、`progress_notes_json='[]'` | 唯一 UUID 主键 + `UNIQUE(employee_id, idempotency_key)` + 员工主键行锁 |
| `pending` / `in_progress` | 前台 `source="user"` `RequestGuidance` 首轮认领 | 原状态不变（递增 `remind_count`） | 按 `priority DESC, created_at ASC, guidance_id ASC` 取最多 `WISP_GUIDANCE_INJECT_MAX_PER_TURN`（默认 `2`）条到期开放任务，原子置 `remind_count + 1`、`last_reminded_at = UTC_TIMESTAMP(6)`、`next_remind_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL remind_interval_hours HOUR)`、`version + 1`；`source="business"` 严禁触发 | 锁员工主键行 + 按 `guidance_id ASC` 主键加锁 |
| `pending` / `in_progress` | `update_guidance_note(status="in_progress")` | `in_progress` | 未过 `expires_at`；追加 `{at, status, note}`（≤20 条），更新 `resolution_summary`、`last_wisp_updated_at`、推进冷却 `next_remind_at`、`version + 1` | `WHERE guidance_id = ? AND employee_id = ? AND status IN ('pending','in_progress') AND version = ?` |
| `pending` / `in_progress` | `update_guidance_note(status="done")`（兼容 `mark_consumed`） | `done` | 未过 `expires_at`；写入 `consumed_at`、`last_wisp_updated_at`、`resolution_summary`、`next_remind_at = NULL`、追加进展并 `version + 1` | 同上（原子校验未过期） |
| `pending` / `in_progress` | `update_guidance_note(status="failed")`（兼容 `mark_dismissed`） | `failed` | 写入 `consumed_at`、`last_wisp_updated_at`、`resolution_summary`、`next_remind_at = NULL`、追加进展并 `version + 1`（允许在冷却或临期态如实写回失败原因） | 同上 |
| `pending` / `in_progress` | `run_patrol_once()` 或注入/写入前顺带清扫 | `expired` | `expires_at <= now` 或 `remind_count >= max_reminders AND (next_remind_at IS NULL OR next_remind_at <= now)`（保证末次提醒当轮及末次冷却期不被提前误杀）；置 `next_remind_at = NULL`、`version + 1` | 按主键升序批量更新，无二级索引空范围间隙锁 |

- **原生 `RequestGuidance` 方案 A 注入约束**：前台对话不再经 `dynamic_context_provider` 注入 `[提示-N]`，改由 `agent-core` 原生 `RequestGuidance` 在 `source="user"` 每轮仅返回标准 `<system-guidence>`（`kind="action_guidance"`）临时请求消息，绝不落入 `records`、`workspace` 或 SSE 公开流；`topic`、`guidance_text` 与最近 2 条历史回写 `note` 统一脱敏所有内部 ID 与 UUID。
- **活跃水位探测**：`wisp_events` 活跃水位同时感知 `wisp_guidance_notes.consumed_at` 与 `last_wisp_updated_at`，并严格遵守 `<= up_to` 截止时间窗边界。

### 3.6 `wisp_employee_pins` 摘要存储与 `one_time` 并发原子核销

- **零明文原则**：`pin_hash` 仅存 `HMAC-SHA256(AUTH_SECRET_KEY, "wisp-pin:v1:" + pin)`（64 位小写十六进制），严禁在数据库、Redis、响应或日志中存储/回显明文 PIN。
- **并发原子核销**：`web_pin` 登录在 InnoDB 同一事务内执行 `SELECT ..., UTC_TIMESTAMP(6) FROM wisp_employee_pins WHERE pin_hash = %s FOR UPDATE`，过滤 `revoked_at IS NULL`、`used_at IS NULL`、`expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6)`，并复查 `wisp_employees.status = 'active'`；仅当有效且 `one_time = 1` 时原子更新 `used_at = UTC_TIMESTAMP(6)` 并校验受影响行数 `= 1`，保证并发登录严格只有 1 次成功；任何无效/已用/过期/停用情形一律不泄露明细并返回 `401 invalid_pin`。

### 3.7 `wisp_events` 四态生命周期与 Stage 3 写图门槛

| 当前状态 | 触发动作 | 目标状态 | 进入条件与约束 |
| --- | --- | --- | --- |
| 新建 | `create_event` | `open`（或按入参指定 `awaiting_closure` / `done`） | 可选 `creation_idempotency_key` 命中 `uk_wisp_events_idem` 时直接幂等返回既有记录（`deduplicated=true`）；自动计算 `participant_ids`、`root_employee_ids`、`leaf_employee_ids`、`first_relay_at`、`last_relay_at` 并写入 `wisp_event_items` |
| `open` / `awaiting_closure` | `append_event` | `open` | 乐观锁校验 `expected_version`；**仅真正新增交互记录（`added_count > 0`）时**将 `awaiting_closure` 自动回切 `open` 并重算根/叶与起止时间；纯重放且无元数据变更时保持原状态与版本（`deduplicated=true`、`reopened=false`） |
| `open` / `awaiting_closure` | `record_closure_check` | `open \| awaiting_closure \| done` | 原子限定源状态 `status IN ('open', 'awaiting_closure')` 与乐观锁 `expected_version`，更新 `closure_check_json`（含 `last_checked_at`、`root_leaf_activity_watermark`、`next_check_after`）；仅进入 `done` 时写入 `closed_at`；已归档 `done` 或 `merged` 严禁重复核实或倒退 |
| 非 `merged` | `merge_events` | 源 `merged` / 目标维持 `open`（`awaiting_closure` 回切 `open`） | 源写入 `merged_into_event_id=target_event_id` 并保留原 `wisp_event_items` 溯源，同时复制明细至目标并重算目标根/叶；目标不得为 `merged` 或 `done` |

- **Stage 3 本体建图唯一准入门槛**：`list_events_pending_ontology_sync` 严格限定 `WHERE status = 'done' AND version > ontology_synced_version`，`open`、`awaiting_closure` 与 `merged` 事件绝不进入入图队列。
- **敏感证据结构与全字段脱敏约束（`stage2_findings_json`）**：`create_event` 与 `update_stage2_result` 均经 `validate_stage2_findings` 强校验白名单 5 键（`participants`、`bottlenecks`、`evidence_refs`、`open_questions`、`followup_guidance_ids`，全部启用 `extra='forbid'`）：
  - `bottlenecks[*].category` 为共享受控枚举 `Stage2BottleneckCategory`（`passthrough \| waiting_reply \| handoff_gap \| approval_delay \| info_missing \| dependency \| dep \| process \| resource \| other`，保留 `"dep"` 兼容历史契约）；
  - `evidence_refs` 每项仅允许且必须二选一传入 `work_note_id` 或 `artifact_id`（合法 UUID v4）及可选短注记 `note` / `summary`（交互链路关联已由 `wisp_event_items` 维护），直接拒绝 `relay_id`、`kind`、`ref_id`、`content_chunk`、未授权嵌套字段与原件正文；
  - `participants[*].employee_id` 与非空 `bottlenecks[*].employee_id` 在工具提交与最终持久化边界（`RelayMinerService._persist_stage2_submission`）均须通过 `wisp_employees` 精确存在性白名单校验（含 `emp.employee_id == eid` 防止尾随空格误匹配）；
  - 最终落库前由 `collect_all_string_leaves` 递归提取顶层 `summary` 与 `stage2_findings` 全部字符串叶子并交 `SealedTextGuard` 拦截（覆盖 NFKC 归一、2–11 字短独立原件、1 字精确匹配、4–11 字多行短行、6–7/8+ 高熵短码与 12 字滑窗）；任意校验失败一律抛出不含原文的固定错误文案，保持 `stage2_status='pending'` 与 `{}` 零落库。说明：仓储层 `validate_stage2_findings` 本身为结构契约约束，自由文本脱敏由矿工工具与最终持久化边界共同承担。

### 3.8 `wisp_event_edges` 显式因果 DAG 与 6 条合理性硬门禁

- **受控枚举与两层建边**：
  - `edge_type`：`continue | branch | reply_back | merge_join | indirect_handoff`；
  - `link_basis`：`explicit_parent_id | same_correlation | llm_inferred | work_note_backed | legacy_backfill`；
  - 第一层确定性硬贴：优先依 `child.parent_relay_id` 建立 `explicit_parent_id` 边（精确反向必记 `reply_back`，非法手填 `reply_back` / `branch` / 单父 `merge_join` 绝不自动降级绕过校验），再对无入边的同 `correlation_id` 节点依时间与人物衔接建立 `same_correlation` 边；未显式传 `edges` 的兼容调用由仓储层合成 `legacy_backfill` 边；
  - 重复与凭据来源约束：同一对 `(parent_relay_id, child_relay_id)` 冲突重复声明一律拒绝，完全一致的重复声明保持幂等；`link_basis='work_note_backed'` 仅限 `indirect_handoff` 并绑定真实工作笔记凭据，人工声明 `explicit_parent_id` / `same_correlation` 亦核验真实指针与同链条件。
- **6 条服务端合理性硬门禁**（落库前统一校验，任一失败即整批拒绝且零半落库脏数据）：
  1. **无孤岛与唯一根有向连通**：多节点事件必须存在**唯一初始根节点**且全图从根有向可达；`extend` / `sweep` 新增节点必须可从已有节点有向到达（禁倾倒孤立子链）；`merge_events` 始终强校有向连通（兼容正/逆时间顺序，支持单事务合入 `extra_items`，禁止先 `append_event` 再失败留脏数据）；
  2. **合法端点与禁自环**：`parent_relay_id != child_relay_id`，端点须属本事件已有或同批节点；
  3. **时间因果单调**：`parent.created_at <= child.created_at`；
  4. **人物衔接与口头转交凭据**：`continue`/`branch` 须 `child.from in {parent.to, parent.from}`；`reply_back` 须精确反向（`child.from == parent.to and child.to == parent.from`）；`merge_join` 子节点须具备 `>=2` 条父边且每条满足人物衔接；`indirect_handoff` 仅允许且必填 `evidence_note_id`（真实存在、未撤回、`created_at <= cutoff_at`、归属 `parent.from`/`parent.to`/`child.from` 之一），`link_basis` 强制记 `work_note_backed`；
  5. **DAG 无环校验**：完整事件边集执行 Kahn 拓扑排序判环并重算 `wisp_event_items.hop_order` 为真实拓扑深度（入度 0 节点为 `0`，子节点为 `max(depth[parent]) + 1`）；
  6. **脱敏守卫**：`reason` 长度 `<=200`，统一经共享 `SealedTextGuard`（笔记与 `peeked_notes`）及键集分页全量有界流式扫描器 `StreamingFileTextGuard`（参与员工全部未删除的隐藏（`private`）或敏感文本原件，无 200 条与 64KB 截断，原件缺失或不可读时 fail-closed 拒绝，单批次仅扫描一次）校验，覆盖归一化 1 字精确匹配、2–11 字短文本嵌入、>=12 字滑窗、多行短行与高熵短码，且不向追溯 Agent 暴露任何原件内容或元数据。
- **活跃分支末端与根/叶重算**：`root_relay_ids` 取入度 0 节点；`open_tip_relay_ids` 取无出边节点（同人双分支互不误消，回传后原分支退出末端、回传节点成新末端）；`root_employee_ids` / `leaf_employee_ids` 分别由上述集合的 `from_employee_id` / `to_employee_id` 去重保序得出。

### 3.9 `wisp_external_references` 方案 1 动态消解与 `wisp_chat_turn_citations` 实时回显

- **零正文副本原则**：两张表仅存 `(employee_id, ref_type, ref_id)` 指针与最小排序元数据，严禁落盘正文、标题、文件名或归属人姓名快照。
- **方案 1 动态消解与懒清理**：`GET /references` 实时回查源表（原件/笔记仅放行他人 `visibility='shareable' AND withdrawn_at IS NULL`，协同仅放行本人参与且未 `closed` 的记录）；发现失效指针即异步清理且绝不在响应中泄露标题/归属/存在性。单条查看（`GET /artifacts/{id}`、`/content`、`GET /work-notes/{id}`、`GET /relays/{id}`）及 `POST /chat/stream` 命中无权/私密/已删/已撤回条目时返回 `404` 并懒清理旧指针。
- **历史引用实时鉴权回显**：`GET /chat/tree` 批量按源表当前权限实时解析 `wisp_chat_turn_citations`；有效返回 `available=true` 与实时 `title`、`owner_display_name`、`status`，失效强制返回 `available=false`、`title=null`、`owner_display_name=null`、`status='unavailable'`。

---

## 4. 迁移、备份与脱敏样例记录

### 4.1 迁移、回滚与备份恢复说明

- **历史数据兼容与演进**：后续新增非空业务列须先以可空或带默认值方式上线（`JSON` 列除外，由应用层补默认值），回填完成后再收紧校验；未来若演进为多租户或独立审计表，须单立增量迁移任务。
- **迁移回滚**：每次变更 DDL 前保留只增不改的版本迁移记录与回滚说明；严禁在生产库直接 `DROP TABLE` 清空业务台账。
- **权威库备份与派生记忆重建**：MySQL 8.4 中 `wisp_*` 十一表与 `agent-core` `records` 为**唯一权威数据**，需按运维策略做定时全量备份与 binlog 增量备份；`HY_MEMORY_STORAGE_DIR`（默认 `./data/hy_memory`）为可恢复的长期记忆派生存储，需定期快照并在需要时结合 `wisp_work_notes` 与 `records` 进行核对修复。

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
      "storage_uri": "local://artifacts/2026/12/a1111111-1111-4111-8111-111111111111.pdf",
      "filename": "release-checklist-example.pdf",
      "mime_type": "application/pdf",
      "size_bytes": 48120,
      "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "sensitivity_level": "unclassified",
      "visibility": "private",
      "render_status": "skipped",
      "rendered_storage_uri": null,
      "rendered_mime_type": null,
      "rendered_size_bytes": null,
      "rendered_sha256": null,
      "rendered_page_count": null,
      "render_workflow_id": null,
      "render_gap_id": null,
      "render_error_code": null,
      "rendered_at": null,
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
      "relative_path": "release/window.md",
      "active_path": "release/window.md",
      "title": "常规发版窗口",
      "description": "常规发版窗口为每周四 20:00 至 21:00（北京时间），需提前半天冻结配置。",
      "sha256": "1ff559601f8459b9eea1f68cea741980e80c9d4fbbec6c73f80904f030ed182b",
      "size_bytes": 97,
      "line_count": 1,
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
      "cited_artifact_ids_json": [],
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
      "source_event_id": null,
      "idempotency_key": null,
      "status": "pending",
      "expires_at": "2027-01-03T03:05:00.000000Z",
      "consumed_at": null,
      "producer_agent": "frozen_avatar",
      "priority": 50,
      "dedup_key": null,
      "remind_interval_hours": 12,
      "max_reminders": 3,
      "remind_count": 0,
      "next_remind_at": "2026-12-27T03:10:00.000000Z",
      "last_reminded_at": null,
      "last_wisp_updated_at": null,
      "progress_notes_json": [],
      "resolution_summary": null,
      "version": 1,
      "created_at": "2026-12-27T03:10:00.000000Z",
      "updated_at": "2026-12-27T03:10:00.000000Z"
    }
  ],
  "wisp_employee_pins": [
    {
      "pin_id": "28888888-8888-4888-8888-888888888888",
      "employee_id": "f6666666-6666-4666-8666-666666666666",
      "pin_hash": "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
      "one_time": 0,
      "expires_at": null,
      "used_at": null,
      "revoked_at": null,
      "created_at": "2026-12-27T03:15:00.000000Z",
      "updated_at": "2026-12-27T03:15:00.000000Z"
    }
  ]
}
```
