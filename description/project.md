# 灵犀（Wisp）后端服务

> **适用范围：** 本文件定义 `灵犀（Wisp）后端服务`（`wisp-be`）的定位、北极星目标、系统边界、核心流程与全局阅读入口。所有正式开发前必须先阅读本文件。

---

## 1. 项目定位与北极星目标

`灵犀（Wisp）后端服务` 是面向企业运转本体论（Enterprise Ontology）持续构建与治理的后端服务，基于 `Python / FastAPI` 构建并启用 AI / Agent 后端模式。

### 1.1 北极星目标

把分散在企业员工头脑、日常沟通、非结构化文件与孤立工具中的碎片信息，以最低人类摩擦成本，持续提炼、确权并维护成一套「真实、可溯源、合规隔离、可被下游直接消费与行动」的企业运转本体论（Enterprise Ontology）。

### 1.2 两大最高指导思想

1. **极简图内核 + AI 自涌现本体**：不预定义僵化的多层业务子图 Schema；系统仅提供最小通用三原语（`:OntologyNode`、`:RELATES` 边、`:Evidence` 锚点）与可插拔信息采集通道（`Signal -> Evidence`），由 AI 持续自主发现实体类别、关系语义与组织结构，并通过向量消歧、缺口探测与冲突显性化完成自维护（Self-Gardening）。具体数据契约见 [企业本体论存储架构与数据契约](architecture/data/ontology-storage.md)。
2. **Day-1 ROI（开箱即用帮公司省钱）**：不硬化图结构，而是通过三大价值发现透镜引导 AI 优先发掘立即可变现价值：
   - **员工技能与 AI 提效范式沉淀**（正向资产化）；
   - **流程增值节点 vs 纯“传话筒”识别**（沿协作链路 `A → X → B` 量化信息转换增量、工具使用与阻塞耗时）；
   - **管理层 ROI 与人才决策视图**（必须多源交叉验证、与员工端正向激励视图严格权限隔离，且坚守人机权责硬边界：AI 只输出可溯源证据与洞察，人事决策权永远归属人类）。

### 1.3 六大设计目标

1. **活的企业运转本体骨架**：覆盖人与组织（含“谁真正懂什么”）、流程与隐性 Know-how、资产与工具、目标瓶颈与禁区、组织 AI 准备度（公开透明，绝不暗箱）。
2. **多通道低摩擦本体采集**：自然对话访谈只是手段之一，还包括资料与数据投喂、组织元数据及定向追问等持续演进入口。
3. **证据链与确权闭环**：每条本体结论强证据溯源、源头确权/纠错后晋升权威本体、冲突显性化与可撤回隔离。
4. **目标驱动的主动缺口感知与自驱收敛**：衡量完备度、置信度与新鲜度，自动识别缺口并规划补采，面向不同角色投影可消费视图。
5. **信任墙、合规与人机权责边界**：租户绝对隔离（阶段一以单公司独立部署实例隔离，实例内强制 `owner_employee_id` 隔离；未来多租户拓展时叠加租户键）、角色分级可见与全链路审计、敏感资料先隔离经人审批再入本体、人机权责硬边界（AI 不越权发布/放行/做人事决策、不做虚假承诺）。
6. **下游可消费性与双向反哺环**：为规划、构建与运行等下游环节供血，并接受下游定向求证反哺持续保鲜。

### 1.4 通用组件复用方向

- **`agent-core`（已确认唯一底层运行时）**：必须以标准 Python 包依赖方式直接接入 **`agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`**（`pyproject.toml` 包名 `agent-core`，导入模块 `agent_core`；补齐 `pymupdf`/`Pillow` 视觉阅读依赖以支撑原生 `PDFViewer`，锁定提交不漂移上游 HEAD，**严禁复制粘贴源码**），强制使用 **`agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`** 作为前台个人 Wisp 唯一底层运行时，**严禁自研工具循环、会话状态机或信箱调度器**。
  - 持久化复用 `MySQLStorage`（`schema_sql("mysql")` 创建 5 张框架表，与现已演进的 11 张 `wisp_*` 业务表同库分前缀共存，共 16 张表）；
  - 长期记忆复用 `agent_core.hy_memory` **`preset='full'`**（8 工具 + `allow_current_turn_archive=True` + 轮后 `on_turn_complete(run_evolve=True)`，按 `user_id=employee_id, workspace_id="wisp", agent_id="wisp"` 隔离）；**强制关闭**内置 `search_memory`、`view_memory_query` 与 `auto_index_memory=False`，且 `Models.embedding=None` 规避互斥 `ValueError`。
- **`presence`（Library-First 方向）**：按需复用实时语音与互动桥接能力（含 `VoiceHandler`、`MessageWriter` 与打断实听字数回执；具体集成契约与版本策略待后续架构设计任务确认）。

### 1.5 AI / Agent 能力边界（占位）

- 本服务启用大模型推理、提示词编排、工具调用与多轮 Agent 工作流能力；其中**阶段一前台个人 Wisp 的 3 组 16 个 Wisp 业务工具清单已确认**（组一 **10 个** = 6 个个人 Markdown 笔记工具 `list_work_notes` / `read_work_note` / `create_work_note` / `edit_work_note` / `manage_work_note` / `search_work_notes` + 4 个原件工具 `list_public_artifacts` / `inspect_artifact` / `manage_my_artifact` / **`view_artifact_pdf`**，组二 5 个，组三 1 个 `recall_my_context`；主视图默认 **29 静态 + 1 动态 `read_inbox_messages` = 30 函数**；当 `WISP_MCP_CONCH_ENABLED=true` 时仅在前台个人 Wisp 额外挂载匠擎工坊 Forge 双工具 **`artisan_conch`** + 静默 **`report_user_need`**，变为 **31 静态 + 1 动态 = 32 函数**；方案 A 受限评估保持 **3 定制 + `finish_task` = 4**、后台冻结分身保持 **7/11** 与矿工只读 **6/10**，严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`，详见 [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](capability/infrastructure/mcp-conch-integration.md)），个人工作笔记正文单一事实来源迁至 `DATA_DIR/work_notes/<employee_id>/<relative_path>`（MySQL `wisp_work_notes` 保留 20 列轻索引，受 `WISP_WORK_NOTE_MAX_BYTES=524288`、`WISP_WORK_NOTE_READ_MAX_LINES=200`、`WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500` 约束）；原件采用双轨存储——原始文件恒存 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>`（默认 `private` 隐藏、本人切换 `shareable` 公开，`GET /artifacts/{id}/download` 与 `show_artifact` **100% 恒发原件**），开启自动转换时经 `artisan_conch`（`caller_app="wisp-ingest"`）转换标准可读 PDF 惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf` 供 `view_artifact_pdf`（`agent-core` `PDFViewer`）逐页视觉查看，`delete_artifact` 同步级联删除双轨文件；双层候选集员工检索子 Agent 位于 `app/agent/employee_finder/`，跨 Agent 通用工具基础能力位于 `app/tool/`；统一通过 **`agent_core.RegisteredTool`** 配合 **`ToolRegistry`** 与 **`FeedbackOnlyHook`** 注册以实现结构化结果与模型可读正文分离（详见 [前台个人 Wisp 系统架构与协同契约](architecture/system/wisp-agent-architecture.md) 与 [上下文、交互与工具精确契约](architecture/system/wisp-context-and-interaction.md)）。Wisp 聚焦前台员工服务与组织协作脉络，通用原子能力供给与脱敏业务需求归集交由匠擎工坊 Forge 承担（`report_user_need` 静默上报，绝不阻断对话或向用户透传）。**本体论写入与治理工具延后**，定稿后直接按 `RegisteredTool` 插件式注入。
- 具体 LLM 与 `hy-memory` Embedding 模型选型、上下文预算、提示词模板细则及后置阶段后台能力仍待后续设计任务确认。
- AI / Agent 输出一律视为候选提炼或辅助建议，未经证据溯源与源头确权/人类审批不得直接晋升权威本体，不得越权执行发布、放行或人事决策，也不得做出虚假承诺。

### 1.6 阶段一演进策略（单公司 · 前台个人 Wisp 优先 · 零图耦合）

- 阶段一已确认采用**单公司独立部署**形态（无 `wisp_tenants` 与阶段一冗余 `tenant_id`，唯一业务隔离键为服务端可信注入的 `owner_employee_id`），优先落地每位员工唯一常驻的**前台个人 Wisp**。
- 采用**三层记忆/台账（选法 A）**（`workspace_*` + `agent_core.hy_memory` `preset='full'` + MySQL `wisp_work_notes`）并严守「落账不替代 + 协同不读脑」两条铁律；跨同事协同采用**方案 A（保守透明）**且直答强校验 `cited_note_ids`；语音支持合适时机轻声开口提醒（`voice_reminded_at` 单次去重）。
- 平面 2 已确认 **`MySQL 8.4 LTS`**（现已演进为 11 张 `wisp_*` 业务表含 `wisp_guidance_notes`、20 列轻索引表 `wisp_work_notes` 及新增 10 个渲染元数据列的 `wisp_artifacts`，与 `agent-core` 5 张框架表共库合计 16 张表，迁移 `009` 与 `010-artifact-rendered-pdf.sql` 均暂未在实机业务库 `wisp` 自动执行，见 [wisp-mysql-schema.md](architecture/data/wisp-mysql-schema.md)）；前台个人 Wisp **零 Neo4j 图数据库耦合**，后台本体建图多 Agent 延后推进，本阶段暂不设计或实现其内部逻辑。

---

## 2. 核心职责与系统边界

| 参与方 | 职责定位 | 数据与接口边界 |
| --- | --- | --- |
| `灵犀（Wisp）后端服务`（本服务） | 承载企业运转本体论的采集接入、证据链管理、确权晋升、缺口感知、合规隔离与下游投影治理，维护权威状态与全链路审计记录 | 仅暴露 `description/api/` 约定的接口；严格执行租户绝对隔离（阶段一通过单公司独立部署实例隔离，实例内强制 `owner_employee_id` 隔离；未来多租户拓展时叠加租户键）与角色分级可见；不越权读取外部私有库 |
| `<上游调用方/客户端>` | 承载自然对话访谈、资料与数据投喂、组织元数据同步、确权审批及多角色视图消费等多通道入口 | 传递可信会话凭据；客户端传入的操作者身份字段不得直接用于授权判定 |
| `<外部依赖系统与通用复用组件>` | 提供模型推理与向量服务、统一身份认证、持久化存储，以及计划以 Library-First 方式复用的通用 `agent-core` 与 `presence` 能力 | 敏感或隐藏资料先隔离保护，经本人公开或确认后再共享/入本体；跨系统调用须明确超时、幂等、重试与失败对账语义 |

---

## 3. 核心业务流程与状态主线

> 以下为概念级主线骨架；具体业务流程、状态机、接口与表结构待后续设计任务确认后再补充细化。

```mermaid
flowchart LR
    A[多通道采集与资料投喂] --> B[敏感隔离与证据提取]
    B --> C[源头确权/纠错晋升权威本体]
    C --> D[缺口感知补采与下游消费反哺]
```

- **权威状态**：所有关键本体状态变更必须经证据溯源与源头确权/审批校验后，由服务层事务提交并落库确认；不得将未校验的外部输入或模型文本直接当作权威本体。
- **幂等与恢复**：涉及写操作、确权晋升、撤回隔离与外部副作用的流程，需明确请求幂等键、并发锁或乐观版本控制，以及依赖超时后的状态核对方式。

---

## 4. 全局开发与质量原则

1. **契约先行**：变更对外接口、核心数据字段或环境变量时，必须在同一变更中同步更新 `description/`、`.env.example` 与验收记录。
2. **分层单向依赖**：遵循 `router -> service -> repository / infrastructure`，禁止数据层或基础设施层反向依赖路由层。
3. **数据目录严格隔离**：真实运行数据仅写入 `data/`；测试使用 `tests/fixtures/` 与 `tests/tmp/`；实验产物留存 `experiment/`。
4. **安全与脱敏**：日志与对外错误响应禁止包含原始凭据、个人隐私信息或内部异常堆栈。
5. **模型视角隔离与人机权责边界**：严格遵守 AI / Agent 规范，严禁向模型注入内部运行追踪信息；敏感资料先隔离经人审批再入本体，AI 不越权发布/放行/做人事决策、不做虚假承诺。

---

## 5. 文档与阅读入口

| 目标 | 推荐入口 |
| --- | --- |
| 了解代码协作与开发硬性规范 | [`AGENTS.md`](../AGENTS.md) |
| 浏览全库文档目录与专题索引 | [项目文档导航](readme.md) |
| 编写、命名或审查描述文档 | [文档撰写风格手册](documentation.md) |
| 查看外部接口契约与接入方式 | [API 接口总览](api/readme.md) |
| 了解前台个人 Wisp 架构、3 组 16 工具（默认 29 静态 + 1 动态 = 30 函数，开启 Forge 双工具时 31 静态 + 1 动态 = 32 函数）与方案 A 协同协议 | [前台个人 Wisp 系统架构与协同契约](architecture/system/wisp-agent-architecture.md) |
| 了解前台上下文 5 层装配、三层记忆（选法 A）、双轨原件视觉阅读、工具契约与语音提醒 | [前台个人 Wisp 上下文、交互与工具精确契约](architecture/system/wisp-context-and-interaction.md) |
| 查看 11 张 MySQL 业务表（共 16 表，含 `wisp_work_notes` 轻索引与 `wisp_artifacts` 10 个渲染元数据列）、状态机与 `cited_note_ids` 门禁 | [前台个人 Wisp MySQL 8.4 十一表数据契约](architecture/data/wisp-mysql-schema.md) |
| 了解企业本体论三平面存储、Neo4j 原语与索引契约 | [企业本体论存储架构与数据契约](architecture/data/ontology-storage.md) |
| 了解后台跨员工交互事件链挖掘、Temporal 4 检查点与 Stage 2 脱敏约束 | [后台跨员工交互事件链挖掘 Agent 架构](architecture/system/relay-miner-architecture.md) |
| 了解 Temporal 配置、默认关闭零依赖边界与离线回放前提 | [Temporal 持久化工作流接入底座](capability/infrastructure/temporal-integration.md) |
| 了解匠擎工坊 Forge / MCP 网关双入口（`artisan_conch` + 静默 `report_user_need`）、10 项非密钥配置、上传自动转标准 PDF、敏感阻断与六态/四态降级契约 | [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](capability/infrastructure/mcp-conch-integration.md) |
| 查看功能上线六维验收标准 | [通用验收清单](standard/acceptance.md) |
| 设计与分析技术验证实验 | [实验验证规范](standard/experiment.md) |
| 新增或修改模型提示词与工具参数 | [提示词工程规范](standard/prompt-engineering.md) |
| 设计多轮 Agent 上下文与记忆生命周期 | [多轮 Agent 上下文与记忆管理规范](standard/agent-context-management.md) |
| 设计或改造面向模型的工具反馈正文 | [工具反馈渲染规范](standard/tool-feedback.md) |

---

## 6. 待业务负责人确认清单

> 初始化阶段尚未明确的信息暂列如下，正式进入业务开发前请逐项确认并回填本文与对应专题：

| 待确认项 | 当前状态 | 负责方 |
| --- | --- | --- |
| 企业运转本体论的核心实体建模、权威数据归属与保留/撤回周期 | 核心图数据库已确认选型为 **`Neo4j 5.26 Community（LTS）`**，三原语基线契约见 [ontology-storage.md](architecture/data/ontology-storage.md)（当前阶段本体论建设延后）；业务保留/撤回周期仍待业务负责人确认 | 待指定 |
| 上下游系统清单、部署形态与认证/分级权限契约 | **阶段一部署形态已确认：单公司独立部署**（无 `wisp_tenants` 与冗余 `tenant_id`，唯一业务隔离键为 `owner_employee_id`）；上下游清单与认证/分级权限契约（以及未来多租户拓展）待业务负责人确认 | 待指定 |
| 服务端口、API 前缀、前端子路径、`pyproject.toml` 依赖清单、关系型治理库引擎（分项 `MYSQL_*`）与对象存储实现 | **已确认**：开发宿主机端口 `10000`（be，容器内 `8000`）/ `10080`（fe）/ `10306`（mysql）/ `10379`（redis）/ `10474`（neo4j HTTP）/ `10687`（neo4j Bolt）/ `10723`（temporal gRPC）/ `10823`（temporal UI）；统一路径前缀（无 `/dev` 前缀）前端 `/artisan-engine/wisp/`、后端 `APP_PATH_PREFIX=/artisan-engine/wisp/api`（探针保留根 `/health` 与 `/healthz`）；依赖清单已确认使用 `pyproject.toml`；平面 2 关系库引擎已确认 **`MySQL 8.4 LTS`**（分项 `MYSQL_*`，开发 `127.0.0.1:10306` / 部署 `mysql:3306`，已演进为 11 张 `wisp_*` 业务表与 `agent-core` 5 张框架表共库合计 16 张表，见 [wisp-mysql-schema.md](architecture/data/wisp-mysql-schema.md)）；核心图数据库已确认 **`Neo4j 5.26 Community（LTS）`**；外部对象存储实现仍待架构/运维确认 | 待指定 |
| 模型服务选型（前台 LLM、`hy-memory` LLM / Embedding 模型及向量维度）、上下文预算与失败降级策略 | 待架构/模型负责人确认（启用 `hy-memory` 时 `agent-core` 内置 `Models.embedding=None`） | 待指定 |
| 外部依赖与模型服务的凭据需求、注入与轮换策略（如 `AUTH_SECRET_KEY`、`NEO4J_PASSWORD`、`HY_MEMORY_LLM_API_KEY`、`HY_MEMORY_EMBEDDING_API_KEY`、`EXTERNAL_SERVICE_API_KEY`、`LLM_API_KEY` 等 `<外部凭据>`，`.env.example` 保持密钥留空） | 待安全/运维确认 | 待指定 |
| `agent-core` 与 `presence` 的 Library-First 集成方式、边界与版本策略 | **`agent-core` 已确认**：以标准 Python 包依赖接入 **`agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`**（补齐 `pymupdf`/`Pillow` 视觉阅读依赖，锁定提交不漂移上游 HEAD，禁拷贝源码），强制使用 `agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool` 作为前台个人 Wisp 唯一运行时并启用 `hy-memory` `preset='full'`（禁用内置记忆），严禁自研工具循环、会话状态机或信箱调度器；`presence` 的集成契约与版本策略仍待架构负责人确认 | 待指定 |
| 关键接口的并发量级、幂等窗口与异常降级策略 | 待业务负责人确认 | 待指定 |
