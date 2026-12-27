# 企业本体论存储架构与数据契约

> **文档状态说明：** 本契约用于定义 `灵犀（Wisp）后端服务`（`wisp-be`）的存储平面划分、极简图内核数据模型与基线约束/索引设计。文中严格区分：
>
> - **已确认架构决策**：极简图内核 + AI 自涌现本体、Day-1 ROI 三大价值发现透镜、核心本体图数据库选用 `Neo4j 5.26 Community（LTS）`、三大通用图原语（`:OntologyNode`、`:RELATES`、`:Evidence`）、认知四态与 Sealed Holding Area 隔离红线。
> - **尚未落库 / 待确认约定**：关系型治理库具体引擎（`DATABASE_URL`）、对象存储实现、Embedding 模型与向量维度、具体 API 路径与 `app/repository` 写入实现均尚未落地，基线约束与索引随 `wisp-deploy/neo4j/init/001-baseline-schema.cypher` 初始化执行，应用代码当前尚未接入。

---

## 1. 设计指导思想与三平面存储架构

本存储架构直接承接 [项目说明](../../project.md) 中的北极星目标、六大设计目标及两大最高指导思想（**极简图内核 + AI 自涌现本体**、**Day-1 ROI 开箱即用帮公司省钱**），不为具体业务领域预定义僵化的多层子图 Schema，而是通过最小通用原语与三平面分工兼顾演进灵活性、强证据溯源与合规隔离。

```mermaid
flowchart LR
    Channels[多通道采集 Signal] --> Holding[平面 3: 原件存储与 Sealed Holding Area]
    Holding -->|敏感审批未通过| Blocked[隔离暂存区 禁止入图与索引]
    Holding -->|脱敏与审批通过| Gov[平面 2: 轻量治理与台账库 关系型 DB]
    Gov -->|授权与审计留痕| Graph[平面 1: 核心本体图存储 Neo4j 5.26 Community]
    Gov -->|脱敏文本候选| Vec[语义向量消歧 Neo4j 原生向量索引候选]
    Vec -.->|实体消歧与入口召回| Graph
    Graph -->|Cypher 多跳与透镜投影| Views[分角色可消费视图与双向反哺]
```

| 存储平面 | 选型与状态 | 权威职责边界 | 安全与隔离约束 |
| --- | --- | --- | --- |
| **平面 1：核心图存储** | **`Neo4j 5.26 Community（LTS）`**（**已确认**） | 承载自涌现本体图谱（`:OntologyNode`、`:RELATES`、`:Evidence` 锚点）、Cypher 多跳路径分析，以及 Day-1 原生向量索引候选 | 不冗余存放未脱敏敏感正文；默认库 `neo4j` 内由 `app/repository` 强制注入 `tenant_id` 过滤 |
| **平面 2：轻量治理与台账库** | **关系型 DB，引擎待确认**（沿用 `DATABASE_URL`） | 承载多租户认证/RBAC、员工花名册、知情同意、原始消息留痕、敏感资料审批单、不可篡改 append-only 审计日志及 `agent-core` 运行态 | 认证、授权、审批与审计记录的权威来源，不以图库状态替代关系库鉴权与审批结论 |
| **平面 3：原件存储 + Sealed Holding Area + 语义向量消歧** | **对象存储实现与 Embedding 选型待确认** | 原始上传文件与未审批敏感资料的独立隔离暂存区；实体消歧与 GraphRAG 入口召回优先使用 Neo4j 5.26 原生向量索引，保留未来平滑切换外部向量库的抽象 | **未通过人类审批的敏感资料严禁进入 Neo4j 与向量索引**；撤回时须同步失效对应向量候选 |

> **阶段一前后台解耦说明：** 阶段一前台个人 Wisp 不直接读写 Neo4j，所有原始交互、工作笔记、隔离原件与跨同事协同均先通过平面 2 / 平面 3 轻量台账解耦缓冲，待后置阶段消费入图。详见 [前台个人 Wisp 系统架构与协同契约](../system/wisp-agent-architecture.md)。

---

## 2. 极简图内核数据契约（Neo4j 三大通用原语）

为防止业务概念迭代导致图 Schema 失控膨胀，核心本体图谱仅使用 **3 类通用原语**（`:OntologyNode`、`:RELATES`、`:Evidence`）以及 1 类结构化溯源边（`[:EVIDENCED_BY]`）。

> **通用字段约定：** 所有时间字段统一使用带时区 UTC ISO-8601 字符串或 Neo4j `datetime`（统一 UTC）；所有变更对象维护整型乐观锁 `version`；所有原语必须携带非空 `tenant_id` 作为租户硬隔离键。

### 2.1 `:OntologyNode`（通用本体节点）

承载组织、人员角色、流程步骤、资产/工具、业务目标/禁区、技能与 AI 提效范式、以及争议断言（`kind="claim"`）等所有由 AI 持续涌现的实体概念。

| 属性名 | 类型 | 必填 | 默认值 | 来源 | 敏感等级 | 索引 / 约束与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `id` | `string` (UUID) | 是 | 生成 | 服务端 | 内部标识 | 全局唯一主键，约束 `ontology_node_id_unique` |
| `tenant_id` | `string` | 是 | 无 | 可信会话 | 租户隔离 | 必填租户硬隔离键，所有查询强制过滤 |
| `scoped_key` | `string` | 否 | `null` | 服务端 | 内部控制 | 格式 `tenant_id:canonical_key`，用于单属性唯一兜底，约束 `ontology_node_scoped_key_unique` |
| `kind` | `string` | 是 | 无 | AI / 业务 | 公开业务字段 | 开放式实体类别（如 `role`、`process_step`、`tool`、`playbook`、`claim`），不硬化固定枚举 |
| `tags` | `list<string>` | 否 | `[]` | AI / 业务 | 公开业务字段 | 开放式语义标签集合，支持跨类别投影 |
| `canonical_name` | `string` | 是 | 无 | AI / 确认 | 业务字段 | 规范名称；参与租户范围索引与全文索引 |
| `aliases` | `list<string>` | 否 | `[]` | AI / 合并 | 业务字段 | 同义词、历史名称与消歧合并保留的旧名 |
| `summary` | `string` | 否 | `""` | AI / 确认 | 分级可见 | 脱敏精炼摘要；参与全文索引 `ontology_node_fulltext_idx` |
| `epistemic_status` | `enum` | 是 | `CANDIDATE` | 状态机 | 公开业务字段 | 取值 `CANDIDATE \| CONFIRMED \| DISPUTED \| WITHDRAWN` |
| `confidence` | `float` (`0..1`) | 是 | 计算值 | 服务端 | 公开业务字段 | 基于有效证据源数量、新鲜度与冲突情况重算 |
| `visibility_scope` | `string` | 是 | 最小可见 | 权限策略 | 权限控制 | 角色分级可见范围（如员工端共享视图 vs 管理层决策视图） |
| `valid_from` | `datetime(UTC)` | 否 | `null` | 业务 / 证据 | 公开业务字段 | 事实生效起始时间 |
| `valid_to` | `datetime(UTC)` | 否 | `null` | 业务 / 证据 | 公开业务字段 | 事实失效或被替代时间（`null` 表示当前仍有效） |
| `properties_json` | `string` (JSON) | 否 | `"{}"` | AI / 业务 | 分级可见 | 开放扩展属性容器（或受控扁平属性），禁止写入未脱敏敏感正文 |
| `version` | `int` | 是 | `1` | 服务端 | 内部控制 | 乐观锁版本号，防止并发覆盖 |
| `created_at` | `datetime(UTC)` | 是 | 当前时间 | 服务端 | 公开业务字段 | 节点创建时间（UTC） |
| `updated_at` | `datetime(UTC)` | 是 | 当前时间 | 服务端 | 公开业务字段 | 节点最近更新时间（UTC） |

### 2.2 `:RELATES`（开放语义关系边）

所有业务实体之间的语义连接统一采用基础关系类型 `:RELATES`，避免 AI 持续涌现新动词时导致 Neo4j 关系类型标签无界膨胀；具体关系语义通过属性 `verb` 与 `semantic_label` 表达。

| 属性名 | 类型 | 必填 | 默认值 | 来源 | 敏感等级 | 索引 / 约束与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `id` | `string` (UUID) | 是 | 生成 | 服务端 | 内部标识 | 全局唯一主键，约束 `relates_id_unique` |
| `tenant_id` | `string` | 是 | 无 | 可信会话 | 租户隔离 | 必填租户硬隔离键，须与两端节点 `tenant_id` 严格一致 |
| `verb` | `string` | 是 | 无 | AI / 业务 | 公开业务字段 | 稳定短动词键（如 `hands_off_to`、`uses_tool`、`owns`），参与复合索引 |
| `semantic_label` | `string` | 是 | 无 | AI / 确认 | 公开业务字段 | 面向人类可读的中文/双语语义关系描述 |
| `epistemic_status` | `enum` | 是 | `CANDIDATE` | 状态机 | 公开业务字段 | 取值 `CANDIDATE \| CONFIRMED \| DISPUTED \| WITHDRAWN` |
| `confidence` | `float` (`0..1`) | 是 | 计算值 | 服务端 | 公开业务字段 | 基于引用有效证据集合动态计算 |
| `weight` | `float` | 否 | `1.0` | 服务端 | 公开业务字段 | 关联强度或观测频次权重 |
| `evidence_ids` | `list<string>` | 是 | `[]` | 服务端 | 溯源控制 | 同租户 `:Evidence.id` 引用数组（非空方可晋升 `CONFIRMED`） |
| `valid_from` | `datetime(UTC)` | 否 | `null` | 业务 / 证据 | 公开业务字段 | 关系生效起始时间 |
| `valid_to` | `datetime(UTC)` | 否 | `null` | 业务 / 证据 | 公开业务字段 | 关系失效时间 |
| `role_in_step` | `string` | 否 | `null` | 流程观测 | 分级可见 | 可选流程观测属性：节点在协作步骤中的角色（如审批、执行、转交） |
| `transform_summary` | `string` | 否 | `null` | 流程观测 | 分级可见 | 可选流程观测属性：脱敏信息转换增量描述 |
| `tool_used` | `string` | 否 | `null` | 流程观测 | 公开业务字段 | 可选流程观测属性：该步使用的工具或 AI 助手标识 |
| `latency_hint` | `string` | 否 | `null` | 流程观测 | 分级可见 | 可选流程观测属性：阻塞/流转耗时观测提示 |
| `version` | `int` | 是 | `1` | 服务端 | 内部控制 | 乐观锁版本号 |
| `created_at` | `datetime(UTC)` | 是 | 当前时间 | 服务端 | 公开业务字段 | 关系创建时间（UTC） |
| `updated_at` | `datetime(UTC)` | 是 | 当前时间 | 服务端 | 公开业务字段 | 关系最近更新时间（UTC） |

> **Neo4j 属性图限制说明：** 属性图中关系边不能直接挂接出边，因此 `:RELATES` 无法直接通过 `[:EVIDENCED_BY]` 指向 `:Evidence`，必须通过 `evidence_ids` 数组引用同租户 `:Evidence.id`（由 `app/service` 与 `app/repository` 在写入事务内校验引用存在且同租户）。若遇复杂多方争议断言，应将争议结论物化为 `kind="claim"` 的 `:OntologyNode`，再通过 `(:OntologyNode)-[:EVIDENCED_BY]->(:Evidence)` 挂接多条支持或反驳证据。

### 2.3 `:Evidence`（轻量证据锚点）与硬不变量

`:Evidence` 仅保存可溯源的轻量锚点与合规状态，权威原始内容留存在平面 2（关系型台账库）或平面 3（对象存储 / Sealed Holding Area），**绝不在图库冗余存放未脱敏敏感正文**。

| 属性名 | 类型 | 必填 | 默认值 | 来源 | 敏感等级 | 索引 / 约束与说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `id` | `string` (UUID) | 是 | 生成 | 服务端 | 内部标识 | 全局唯一主键，约束 `evidence_id_unique` |
| `tenant_id` | `string` | 是 | 无 | 可信会话 | 租户隔离 | 必填租户硬隔离键 |
| `scoped_ref` | `string` | 是 | 无 | 服务端 | 内部控制 | 格式 `tenant_id:source_channel:source_ref`，约束 `evidence_scoped_ref_unique` |
| `source_channel` | `string` | 是 | 无 | 采集通道 | 公开业务字段 | 来源通道（如 `dialogue`、`document`、`org_metadata`、`followup`、`downstream_feedback`） |
| `source_ref` | `string` | 是 | 无 | 平面 2 / 3 | 溯源引用 | 指向关系库记录 ID 或对象存储权威 ID（不含敏感正文） |
| `excerpt_hash` | `string` | 否 | `null` | 服务端 | 校验摘要 | 原文摘录摘要哈希（如 SHA-256），用于防篡改核验与去重 |
| `captured_at` | `datetime(UTC)` | 是 | 当前时间 | 采集通道 | 公开业务字段 | 证据采集时间戳（UTC），用于衡量新鲜度 |
| `sensitivity_level` | `string` | 是 | 策略定级 | 合规分类 | 权限控制 | 敏感分级（如 `public`、`internal`、`restricted`） |
| `approval_status` | `string` | 是 | `pending` | 审批流 | 合规控制 | 敏感审批状态（审批通过后才允许支撑 `CONFIRMED`） |
| `withdrawn_at` | `datetime(UTC)` | 否 | `null` | 撤回动作 | 审计状态 | 证据撤回时间（非空表示已失效撤回，不可再作为有效支撑） |
| `version` | `int` | 是 | `1` | 服务端 | 内部控制 | 乐观锁版本号，覆盖审批状态流转与撤回操作 |

> **证据链硬不变量：**
>
> - 每个 `:OntologyNode` 经 `(n:OntologyNode)-[:EVIDENCED_BY]->(e:Evidence)` 绑定同租户 `:Evidence`；
> - 每条 `:RELATES` 经 `r.evidence_ids` 数组引用同租户 `:Evidence.id`；
> - **无至少一条未撤回（`withdrawn_at IS NULL`）且符合敏感审批要求的有效证据支撑，任何节点或边均不得晋升为 `CONFIRMED`。**

### 2.4 Neo4j 5.26 Community Edition 能力边界与基线约束/索引设计

> **实现状态声明：** 以下约束与索引为**基线契约**，计划随 `wisp-deploy/neo4j/init/001-baseline-schema.cypher` 在空卷首次初始化时落地；当前 `wisp-be/app/` 尚未编写数据库访问代码。

**Community Edition 明确不支持的 4 项 Enterprise 限定能力及工程应对：**

| Enterprise 限定能力 | 影响说明 | `wisp-be` 工程应对 |
| --- | --- | --- |
| 多数据库（`CREATE DATABASE`） | 无法为每个租户创建独立物理数据库 | 统一落入默认库 `neo4j`，由 `app/repository` 强制注入 `tenant_id` 过滤条件，并配套跨租户越权单元测试 |
| 节点/关系键约束（`IS NODE KEY` / `IS RELATIONSHIP KEY`） | 不支持节点键与关系键约束（属性必填且组合唯一） | 由 `id` 单属性唯一约束 + 服务层必填校验替代 |
| 属性存在性约束（`IS NOT NULL`） | 不支持数据库层非空强制约束 | 由 `app/schema`、`app/service` 与 `app/repository` 写入前强制校验，禁止空 `tenant_id` 或空 `id` 入库 |
| 属性类型约束（`IS :: TYPE`） | 不支持数据库层字段类型强约束 | 由领域模型与仓储序列化层严格校验字段类型与枚举取值 |

> **复合唯一约束说明（实测事实与项目选型）：** **Neo4j 5.26.0 Community Edition 实测支持多属性复合唯一约束（`REQUIRE (a, b) IS UNIQUE`）**。本项目基线出于对可空涌现键的兼容性及跨平面单句柄幂等考虑，**主动采用**单属性唯一约束（`id` + 代理键 `scoped_key` / `scoped_ref`），保留下方全部 13 项基线约束与索引命名不变。

**基线约束与索引清单（命名与 `wisp-deploy/neo4j/init/001-baseline-schema.cypher` 逐字对齐）：**

- **单属性唯一约束（5 个）**

| 约束名称 | 作用对象 | 约束属性 | 用途说明 |
| --- | --- | --- | --- |
| `ontology_node_id_unique` | `(:OntologyNode)` | `id` | 本体节点全局 UUID 主键唯一 |
| `ontology_node_scoped_key_unique` | `(:OntologyNode)` | `scoped_key` | 租户内规范键（`tenant_id:canonical_key`）防重兜底 |
| `evidence_id_unique` | `(:Evidence)` | `id` | 证据锚点全局 UUID 主键唯一 |
| `evidence_scoped_ref_unique` | `(:Evidence)` | `scoped_ref` | 租户内通道引用（`tenant_id:source_channel:source_ref`）幂等去重 |
| `relates_id_unique` | `()-[r:RELATES]-()` | `r.id` | 语义关系边全局 UUID 主键唯一 |

- **复合性能范围索引（7 个）**

| 索引名称 | 作用对象 | 索引属性组合 | 主要查询场景 |
| --- | --- | --- | --- |
| `ontology_node_tenant_status_idx` | `:OntologyNode` | `tenant_id, epistemic_status` | 按租户筛选候选、已确权、争议或已撤回节点 |
| `ontology_node_tenant_kind_idx` | `:OntologyNode` | `tenant_id, kind` | 按租户与实体类别聚合投影与缺口统计 |
| `ontology_node_tenant_name_idx` | `:OntologyNode` | `tenant_id, canonical_name` | 租户内按规范名称精确检索与消歧候选查找 |
| `evidence_tenant_status_idx` | `:Evidence` | `tenant_id, approval_status` | 按租户筛选审批态与待核验合规证据 |
| `evidence_tenant_channel_idx` | `:Evidence` | `tenant_id, source_channel` | 按租户与采集通道统计覆盖率与新鲜度 |
| `relates_tenant_verb_idx` | `:RELATES` | `tenant_id, verb` | 按租户与语义动词检索流程链路与工具依赖 |
| `relates_tenant_status_idx` | `:RELATES` | `tenant_id, epistemic_status` | 按租户筛选有效或争议语义关系 |

- **全文索引（1 个）**

| 索引名称 | 作用对象 | 索引属性组合 | 主要查询场景 |
| --- | --- | --- | --- |
| `ontology_node_fulltext_idx` | `:OntologyNode` | `canonical_name, summary` | 实体消歧与关键词召回（查询层必须叠加 `tenant_id` 二次过滤） |

- **向量索引（待确认）**：待 Embedding 模型选型与向量维度确认后，通过 `wisp-deploy/neo4j/migrations/` 增量创建 Neo4j 5.26 原生向量索引，严禁在维度未定前写入硬编码维度脚本。

**迁移、回滚与重建说明：**

- 空卷首次初始化基线 Schema 仅由 `wisp-deploy/neo4j/init/001-baseline-schema.cypher` 执行，严禁在已有数据卷上重复当作升级脚本执行；
- 已有数据卷的增量约束/索引变更（含向量索引）必须沉淀到 `wisp-deploy/neo4j/migrations/`，并在变更前保留回滚脚本与数据快照；
- 若全文或向量索引与图节点属性产生偏差，可基于 Neo4j 权威节点属性重建对应索引；涉及业务合规与审批真值冲突时，以平面 2（关系型台账库）的权威记录与 append-only 审计日志为准执行对账修复。

---

## 3. 认知状态机、证据撤回与敏感隔离边界

### 3.1 四态认知状态机

`:OntologyNode` 与 `:RELATES` 共用四态枚举 `CANDIDATE | CONFIRMED | DISPUTED | WITHDRAWN`：

| 当前状态 | 触发动作 | 目标状态 | 进入条件与原子写入范围 | 并发与幂等约束 |
| --- | --- | --- | --- | --- |
| （新建） | 采集提炼写入 | `CANDIDATE` | `tenant_id` 合法、来源证据已落平面 2/3 并审批放行（非敏感或已批）；单事务写入节点/边与证据引用 | 依赖 `scoped_key` / `scoped_ref` 唯一约束与请求幂等键防重 |
| `CANDIDATE` | 源头确权 / 审批晋升 | `CONFIRMED` | 至少绑定 1 条有效同租户 `:Evidence`（`withdrawn_at IS NULL` 且审批通过）；经源头主体确权，事务同步写平面 2 审计记录 | 乐观锁校验 `version = $expected_version` 并自增 |
| `CANDIDATE` / `CONFIRMED` | 检出冲突证据 | `DISPUTED` | 存在与当前结论互斥的有效证据或人工纠错异议；显性化冲突（复杂断言可物化 `kind="claim"` 节点） | 乐观锁校验 `version`，不静默覆盖既有结论 |
| `DISPUTED` | 裁决仲裁 / 补证收敛 | `CONFIRMED` | 源头负责人或审批角色裁决并绑定最终有效证据；旧冲突保留溯源历史 | 乐观锁校验 `version`，同步写入平面 2 append-only 审计 |
| `CANDIDATE` / `CONFIRMED` / `DISPUTED` | 人工撤回 / 证据失效级联 | `WITHDRAWN` | 源头撤回、合规要求删除或全部支撑证据失效；同步置 `valid_to` 或 `withdrawn_at` 并下线可消费投影 | 幂等可重入（已是 `WITHDRAWN` 不重复记变更） |
| `WITHDRAWN` | 重新举证审批恢复 | `CANDIDATE` | 必须绑定新的有效且已审批 `:Evidence`，重新走候选与确权流程，**禁止直接跳过确权恢复为 `CONFIRMED`** | 乐观锁校验 `version`，平面 2 记录恢复原因 |

### 3.2 证据撤回反向级联降级规则

当某条 `:Evidence` 被标记 `withdrawn_at`（或审批状态转为拒绝/撤回）时，必须触发反向级联处理：

1. **检索受影响对象**：在同 `tenant_id` 内定位所有通过 `[:EVIDENCED_BY]` 引用该证据的 `:OntologyNode`，以及 `evidence_ids` 包含该 `evidence.id` 的 `:RELATES`。
2. **仅依赖该证据的对象**：剩余有效证据数降为 `0`，立即降级或置为 `WITHDRAWN`（退出 `CONFIRMED` 可消费视图与向量召回候选）。
3. **存在多源支撑的对象**：移除失效证据引用，保留其余有效证据并重新计算 `confidence`；若剩余证据之间出现互斥，自动转入 `DISPUTED` 并触发补采确认。
4. **审计与可追溯**：所有撤回与级联降级事件必须写入平面 2 不可篡改 append-only 审计日志；若跨平面更新发生中断，须基于平面 2 撤回事件 ID 执行补偿对账，确保最终一致。

### 3.3 Sealed Holding Area 敏感隔离红线

> **绝对隔离红线：** 所有新上传且敏感等级未知或受限（`restricted`）的原始资料，首先进入平面 3 的 **Sealed Holding Area**（独立隔离暂存区）。在平面 2 完成人类审批放行前：
>
> - **严禁**写入 Neo4j（`:OntologyNode`、`:RELATES`、`:Evidence`）；
> - **严禁**写入关系库权威本体台账表；
> - **严禁**生成或写入语义向量索引。

---

## 4. Day-1 ROI 三大价值透镜在图上的投影

在不硬化多层业务子图 Schema 的前提下，三大 Day-1 ROI 价值透镜全部通过面向 `:OntologyNode` + `:RELATES` + `:Evidence` 的 Cypher 只读投影实现：

| 价值透镜 | 投影目标与图查询语义 | 可消费视图与权限隔离 | 人机权责边界 |
| --- | --- | --- | --- |
| **1. 员工技能与 AI 提效范式沉淀** | 聚合 `kind` 涉及岗位技能、工具与 `playbook` 的 `CONFIRMED` 节点及其 `[:RELATES {verb: 'uses_tool'}]` 等边，识别可复制的高效做法 | 员工端正向激励与知识共享视图（公开透明、鼓励自愿沉淀） | 正向资产化沉淀，禁止暗箱监控或未经告知打分 |
| **2. 流程增值节点 vs 纯“传话筒”识别** | 沿协作链路模式 `A → X → B`（两跳 `:RELATES` 路径）对比中间节点 `X` 的 `transform_summary`、`tool_used`、`latency_hint` 与证据支撑 | 流程诊断与效率改进视图（按角色脱敏呈现瓶颈与转交损耗） | 仅输出基于有效证据的路径观测事实，避免以单一渠道或低置信度推断节点价值 |
| **3. 管理层 ROI 与人才决策视图** | 综合已确权（`CONFIRMED`）节点/边关联的多条独立 `source_channel`、已审批通过（`approval_status = 'approved'`）且未撤回（`withdrawn_at IS NULL`）的有效 `:Evidence` 与流程增值指标，交叉验证提效收益、瓶颈与能力分布 | **严格权限隔离**于员工端视图，仅经平面 2 RBAC 授权的管理层角色可读，且强制满足多源交叉验证门槛 | **硬边界：AI 只输出可溯源证据与洞察，人事决策权永远归属人类，不得自动触发人事/绩效/发布/放行动作** |

---

## 5. 多通道采集（`Signal -> Evidence`）与 AI 自维护（Self-Gardening）

1. **统一采集收口（`Signal -> Evidence`）**：自然对话访谈、资料与数据投喂、组织元数据同步、定向追问以及下游定向求证反馈等所有通道输入，统一先封装为 `Signal`（留痕于平面 2/3 并完成敏感定级与审批门禁），放行后映射为轻量 `:Evidence` 锚点并驱动候选实体/关系提炼，严禁绕过 `Evidence` 直接篡改权威本体。
2. **实体消歧合并**：AI 结合全文索引 `ontology_node_fulltext_idx`、租户规范名索引 `ontology_node_tenant_name_idx` 与（后续落地的）原生向量索引召回候选重复节点；合并时必须保留旧节点的 `aliases`、历史来源引用与 `[:EVIDENCED_BY]` 证据链，并留存可回溯合并记录与撤回/拆分能力，避免不可逆信息丢失。
3. **缺口探测反推补采**：定期衡量各主题域的完备度、置信度与新鲜度（基于 `epistemic_status`、`confidence`、`captured_at`），自动识别无有效证据、长期未刷新或处于 `DISPUTED` 的缺口，规划最小摩擦的定向追问或资料补采任务。
4. **冲突显性化**：面对多源信息矛盾，禁止由模型静默选择其一覆盖；必须将冲突标记为 `DISPUTED` 或物化为 `kind="claim"` 的 `:OntologyNode` 分别挂接支持/反驳证据，交由源头确权或人类仲裁闭环。

---

## 6. 环境配置契约与本地开发连接约定

以下 4 个 Neo4j 环境变量键名已同步写入仓库根目录 [`.env.example`](../../../.env.example)：

| 环境变量键名 | 本地开发默认值 | 容器部署覆写（`wisp-deploy`） | 安全与用途说明 |
| --- | --- | --- | --- |
| `NEO4J_URI` | `bolt://127.0.0.1:10687` | `bolt://neo4j:7687` | Bolt 协议连接地址；部署期由 `wisp-deploy` 显式覆写为容器内服务名 |
| `NEO4J_USER` | `neo4j` | `neo4j`（或最小权限账号，待确认） | Neo4j 连接用户名 |
| `NEO4J_PASSWORD` | 留空（严禁入库） | 由部署 `.env` 注入 | **真实密码仅写入被 `.gitignore` 忽略的本机 `.env`** |
| `NEO4J_DATABASE` | `neo4j` | `neo4j` | Community Edition 仅支持默认库 `neo4j` |

- **关系型治理库定位**：`.env.example` 中的 `DATABASE_URL` 专指平面 2「轻量关系型治理与台账库」，具体数据库引擎（如 PostgreSQL / MySQL / SQLite）尚待架构确认，当前保持 `<数据库连接串>` 占位。
- **本地开发与部署拓扑隔离**：本地开发直接连接本机回环容器 `wisp-neo4j-dev`（`127.0.0.1:10687`），开发期不使用 `wisp-deploy` 编排文件；容器部署期由 `wisp-deploy` 显式覆盖 `NEO4J_URI=bolt://neo4j:7687`，避免开发态 `127.0.0.1` 穿透进后端容器。

---

## 7. 脱敏样例记录

> **注意：** 以下 JSON 与 Cypher 仅为帮助理解三原语契约的**虚构脱敏示例**，不代表任何已落库的真实业务数据或已实现接口。

### 7.1 三原语脱敏 JSON 示例

```json
{
  "evidence": {
    "id": "11111111-1111-4111-8111-111111111111",
    "tenant_id": "tnt_demo",
    "scoped_ref": "tnt_demo:dialogue:msg_0001",
    "source_channel": "dialogue",
    "source_ref": "msg_0001",
    "excerpt_hash": "sha256:0000000000000000000000000000000000000000000000000000000000000000",
    "captured_at": "2026-12-27T07:00:00Z",
    "sensitivity_level": "internal",
    "approval_status": "approved",
    "withdrawn_at": null,
    "version": 1
  },
  "ontology_node": {
    "id": "22222222-2222-4222-8222-222222222222",
    "tenant_id": "tnt_demo",
    "scoped_key": "tnt_demo:process_step:weekly-report-review",
    "kind": "process_step",
    "tags": ["workflow", "reporting"],
    "canonical_name": "周报汇总与风险标记",
    "aliases": ["周报收集"],
    "summary": "将各小组进展摘要整理并标注阻塞风险项。",
    "epistemic_status": "CONFIRMED",
    "confidence": 0.9,
    "visibility_scope": "tenant_shared",
    "valid_from": "2026-12-01T00:00:00Z",
    "valid_to": null,
    "properties_json": "{\"cadence\":\"weekly\"}",
    "version": 2,
    "created_at": "2026-12-20T08:00:00Z",
    "updated_at": "2026-12-27T07:05:00Z"
  },
  "relates": {
    "id": "33333333-3333-4333-8333-333333333333",
    "tenant_id": "tnt_demo",
    "verb": "hands_off_to",
    "semantic_label": "转交至",
    "epistemic_status": "CONFIRMED",
    "confidence": 0.85,
    "weight": 1.0,
    "evidence_ids": ["11111111-1111-4111-8111-111111111111"],
    "valid_from": "2026-12-01T00:00:00Z",
    "valid_to": null,
    "role_in_step": "handoff",
    "transform_summary": "合并阻塞项并附带负责人确认状态",
    "tool_used": "spreadsheet",
    "latency_hint": "约半个工作日",
    "version": 1,
    "created_at": "2026-12-20T08:05:00Z",
    "updated_at": "2026-12-27T07:05:00Z"
  }
}
```

### 7.2 强制租户过滤的两跳路径投影示意（Cypher）

> **参数可信来源：** `$tenant_id` 与 `$allowed_scopes` 必须由平面 2 可信会话与 RBAC 鉴权层注入，严禁直接信任客户端请求参数；下方 `EXISTS` 子查询用于兜底拦截异步撤回级联窗口内尚未完成降级的失效路径。

```cypher
MATCH (a:OntologyNode {tenant_id: $tenant_id})-[r1:RELATES {tenant_id: $tenant_id}]->
      (x:OntologyNode {tenant_id: $tenant_id})-[r2:RELATES {tenant_id: $tenant_id}]->
      (b:OntologyNode {tenant_id: $tenant_id})
WHERE a.epistemic_status = 'CONFIRMED'
  AND x.epistemic_status = 'CONFIRMED'
  AND b.epistemic_status = 'CONFIRMED'
  AND r1.epistemic_status = 'CONFIRMED'
  AND r2.epistemic_status = 'CONFIRMED'
  AND a.visibility_scope IN $allowed_scopes
  AND x.visibility_scope IN $allowed_scopes
  AND b.visibility_scope IN $allowed_scopes
  AND r1.verb = 'hands_off_to'
  AND r2.verb = 'hands_off_to'
  AND EXISTS {
    MATCH (a)-[:EVIDENCED_BY]->(ea:Evidence {tenant_id: $tenant_id})
    WHERE ea.approval_status = 'approved' AND ea.withdrawn_at IS NULL
  }
  AND EXISTS {
    MATCH (x)-[:EVIDENCED_BY]->(ex:Evidence {tenant_id: $tenant_id})
    WHERE ex.approval_status = 'approved' AND ex.withdrawn_at IS NULL
  }
  AND EXISTS {
    MATCH (b)-[:EVIDENCED_BY]->(eb:Evidence {tenant_id: $tenant_id})
    WHERE eb.approval_status = 'approved' AND eb.withdrawn_at IS NULL
  }
  AND EXISTS {
    MATCH (er1:Evidence {tenant_id: $tenant_id})
    WHERE er1.id IN coalesce(r1.evidence_ids, [])
      AND er1.approval_status = 'approved'
      AND er1.withdrawn_at IS NULL
  }
  AND EXISTS {
    MATCH (er2:Evidence {tenant_id: $tenant_id})
    WHERE er2.id IN coalesce(r2.evidence_ids, [])
      AND er2.approval_status = 'approved'
      AND er2.withdrawn_at IS NULL
  }
RETURN a.canonical_name AS upstream,
       x.canonical_name AS middle_node,
       r1.transform_summary AS incoming_transform,
       r2.transform_summary AS outgoing_transform,
       r2.tool_used AS tool_used,
       r2.latency_hint AS latency_hint,
       b.canonical_name AS downstream
LIMIT 50;
```
