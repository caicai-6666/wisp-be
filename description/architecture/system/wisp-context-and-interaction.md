# 前台个人 Wisp 上下文、交互与工具精确契约

> **文档状态说明：** 本契约细化 `灵犀（Wisp）后端服务`（`wisp-be`）阶段一「前台个人 Wisp」的上下文装配、角色人格、三层记忆与台账分工、3 组 8 个业务工具精确契约以及文字/语音主动提醒状态机。文中严格区分：
>
> - **已确认架构决策**：单公司独立部署（无 `wisp_tenants` 与阶段一冗余 `tenant_id`，唯一隔离键为服务端可信注入的 `owner_employee_id`）；三层记忆与台账采用**选法 A**（`workspace_*` + `agent_core.hy_memory` `preset='full'` + MySQL `wisp_work_notes`）并严守「落账不替代 + 协同不读脑」两条铁律；`hy-memory` 开启 `allow_current_turn_archive=True` 并由宿主每轮后调用 `await user_memory.on_turn_complete(run_evolve=True)`，同时强制关闭内置 `search_memory` / `view_memory_query` / `auto_index_memory=False` 且 `Models.embedding=None`；3 组 8 个 Wisp 业务工具统一经 `agent_core.RegisteredTool`、`ToolRegistry` 与 `FeedbackOnlyHook` 注册，附件闭环由前端上传与宿主自动落盘登记演化为 `inspect_artifact`；`resolve_relay` 直答强校验 `cited_note_ids`；语音支持合适时机轻声开口提醒与 `voice_reminded_at` 单次去重。
> - **尚未落位代码 / 待确认项**：本文为架构与契约设计文档，尚未在 `app/` 中编写对应代码，也不涉及后台本体构建多 Agent 逻辑或本体论写入工具。前端 API / WebSocket 细则、`presence` 集成契约与版本策略、前台 LLM 及 `hy-memory` LLM/Embedding 模型与维度选型、以及语音首字延迟指标仍待后续确认。

---

## 1. 单公司前提与上下文 5 层装配契约（吃满 Prefix Cache）

阶段一采用**单公司独立部署**形态：一套 `wisp-be` 实例仅服务一家公司，彻底移除 `wisp_tenants` 与首版业务表、业务工具中的 `tenant_id` 冗余。系统内唯一业务隔离键为服务端从可信认证会话解析并强制注入的 `owner_employee_id`；公司级运行策略（最大跳数、语音主动提醒总开关、冷却窗、默认敏感定级等）收口至应用配置与 `.env`。

为在长会话中最大化复用推理服务端 Prefix Cache，并遵守 [多轮 Agent 上下文与记忆管理规范](../../standard/agent-context-management.md) 与 [提示词工程规范](../../standard/prompt-engineering.md)，下表定义前台个人 Wisp 的 **5 层逻辑职责分工**：

| 层级 | 对应机制 / API | 注入内容 | 缓存与生命周期约束 | 严禁内容 |
| --- | --- | --- | --- | --- |
| 层 1：稳定系统前缀 | `role` + `PromptOptions` | 通用角色人格、表达准则、工具边界、两条铁律与工作区规范 | **字节级恒定**，会话生命周期内不改写，置于请求最前以吃满 Prefix Cache | 动态时间、待办条数、同事花名册、内部运行 ID、节点编号、拓扑信息 |
| 层 2：短期工作脑 | `agent-core` 内置 `workspace_add` / `workspace_replace` / `workspace_delete` | Agent 当前在盯事项、已理清线索、尚未问清的 1 个澄清点 | 配置 `workspace_retention="latest"`，仅保留最新一份工作区快照，避免历史旧稿堆积 | 替代 `wisp_work_notes` 充当正式事实台账；混入他人隐私或未经脱敏原件 |
| 层 3：持久历史轨迹 | `agent-core` `MySQLStorage`（`records` 表） | 经校验的对话与工具交互对；超预算时自动 FIFO 压缩为摘要 | 按原生分词器核算预算并预留输出容量；**语音被打断（Barge-in）时按 `presence` 回执的实听字数截断未听完尾部** | 未校验通过的半成品、内部调度状态、被清理后仍回灌的临时纠错噪音 |
| 层 4：每任务一次只读动态快照 | `dynamic_context_provider` | 主人姓名、部门、岗位、当前通道（`text` 或 `voice`）、`pending_owner_review` 待确认传话极简条数与标题列表、`voice_dnd` 免打扰态，以及 `status='active'` 且未过期的 **`wisp_guidance_notes` 小纸条**（仅 `topic` 与 `guidance_text`，最多 `WISP_GUIDANCE_MAX_ACTIVE` 默认 `5` 条；顺口问完后按乐观锁 `version` 标记 `consumed` 与 `consumed_at=UTC_TIMESTAMP(6)` 实现消费去重） | 由 `dynamic_context_provider` 在**每个任务启动时调用一次**生成只读数据块，不进入历史前缀，避免破坏前缀缓存；`source="business"` 受限协同评估上下文保持 `dynamic_context_provider=None` | 待确认传话全文正文、员工邮箱/凭据、任何内部运行 ID 或追踪标识（含 `relay_id`、`correlation_id`、`guidance_id`、`wisp_tree_id`、`task_id` 等） |
| 层 5：附件轻量引用与双轨输入 | 宿主上传登记 + `AttachmentReference`（媒体）+ `supplemental` 数据块 + `source` 分轨 | 当前轮上传附件的轻量引用（`artifact_id`、`filename`、`mime_type`、`size_bytes`、`approval_status`）；主人输入或同事 Wisp 协同消息 | 文本/办公文档与扩展元信息经 `supplemental` 数据块轻量注入；图片/音频/视频媒体件同步绑定 `agent_core.AttachmentReference(type, file_id)`（`file_id` 与 `artifact_id` 一致） | 将附件全文或 Base64 直接灌进上下文；跨源合并 `user` 与 `business` 消息 |

> **`agent-core` 真实请求渲染顺序说明（`core/context_rendering/messages.py` `build_messages`）：**
>
> 上表按**逻辑职责**分为 5 层；实际送入模型的消息列表顺序由 `build_messages` 固定拼装为：
>
> 1. `[system_prompt（层 1）, *render_history_messages（层 3 历史摘要与往期轨迹）]` —— **真正字节级稳定的 Prefix Cache 前缀**；
> 2. `workspace`（层 2 短期工作脑，`workspace_retention="latest"`）；
> 3. `dynamic_context`（层 4 只读快照，每任务启动时由 `dynamic_context_provider` 调用一次注入）；
> 4. `render_current_input`（层 5 当前输入 + `AttachmentReference` + `supplemental` 附件清单）；
> 5. `*accepted`（本任务已验收的轮内交互轨迹）与 `*temporary`（待清理的临时纠错反馈）。

### 1.1 双轨输入、附件安全与协同评估硬隔离细则

1. **双轨 `source` 严格隔离与协同直答程序级上下文硬隔离**：
   - 主人主会话输入统一标记 `source="user"`，启用 `InboxPolicy(max_interrupts=2, preview_max_chars=80)` 与同源等待项合并。
   - 同事 Wisp 经异步信箱投递的协同消息统一标记 `source="business"`，与主人输入严格分轨隔离；`agent-core` 保证同源合并绝不跨 `user` 与 `business`，回答前检查也不混装不同来源消息，防止后台传话劫持主人当前对话。
   - **协同自动评估与直答判定（禁止只靠提示词）**：入站协同消息的自动评估不在主人 `wisp_tree_id` 主会话中运行，而是在 `agent-core` `AgentRuntime` 上以**独立无私有历史的隔离评估上下文/受限视图**执行：宿主调用公开参数 **`prompt_options=PromptOptions(workspace=False)`**（`AgentRuntime.create/restore` 仅接受 `prompt_options` 公开入参，`include_workspace=False` 只是 `agent.py` 内部解析结果，并非公开参数；且**禁用工作区不会清空历史**，故必须使用独立无私有历史的受限上下文，不加载 `wisp_tree_id` 私有历史），并显式保持 **`dynamic_context_provider=None`**（禁止借主人待办快照注入无关传话或待确认标题）。其 `ToolRegistry` **程序级裁剪**掉 `workspace_*`、`hy-memory`（8 工具）、`inspect_artifact`、`append_work_note` 与 `mark_correction_or_withdraw`，仅暴露受限 `recall_my_context` 与 `resolve_relay`；服务端对该上下文中的 `recall_my_context` **强制硬覆写** `visibility='shareable'`、`withdrawn_at IS NULL`、`include_artifacts=False`、`include_relays=False`（忽略模型传入的 `visibility='all'/'private'`、`include_artifacts=True` 或 `include_relays=True`），使视野严格限定于当前协同请求与本人未撤回 `shareable` 笔记。服务端绑定当前 **`relay_id`**，且 **`resolve_relay(action='reply_direct')` 仅允许在此受限视图中执行**（主人主会话 `source="user"` 禁止执行 `reply_direct`，防止携带私有上下文凭任意合法 ID 代发自由正文；主会话仅处理经主人明确确认的 `reply_after_confirm` 或 `close`，同时保持主人正常 `recall_my_context` 能力不变）。
2. **附件轻量引用与双通道对齐**：
   - 核对 `agent-core` 真实模型，`agent_core.AttachmentReference` 原生仅承载 `type`（`images` / `audio` / `video`）与 `file_id`（小写带连字符 UUID）两字段。
   - 因此，前端上传文件后由宿主自动落盘平面 3 并写入 MySQL `wisp_artifacts`（默认 `approval_status='pending'`）；媒体件可同时挂载 `AttachmentReference(type=..., file_id=artifact_id)`，而 PDF/表格/文本等非媒体原件及扩展展示字段（`artifact_id`、`filename`、`mime_type`、`size_bytes`、`approval_status`）由宿主经每轮 `supplemental` 数据块以受控清单注入模型上下文。Agent 需查阅内容时再自主调用 `inspect_artifact` 分页/分段读取。
3. **数据隔离防注入**：
   - 主人资料、动态快照、附件名与同事传话正文一律作为分隔数据块注入，绝不将外部文本或用户输入中的指令词句提升为 `system` 角色。
   - 临时纠错轨迹遵循 [多轮 Agent 上下文与记忆管理规范](../../standard/agent-context-management.md#2-单轮校验与清理协议)：工具参数/业务规则连续失败时保留最小修正提示，一旦成功提交即全量清理模型侧临时纠错记录，私有审计仍完整留存。

---

## 2. 角色定义（`role`）与三层记忆/台账分工（选法 A · 两条铁律）

### 2.1 角色人格与表达准则

稳定系统前缀 `role` 固定收敛以下行为准则（不写业务实现细节）：

- **定位**：懂分寸的个人工作同步助手与跨同事传话代理；仅服务当前可信主人，忠实记录工作事实并在授权边界内传递同事协作诉求。
- **倾听优先、轻记不唠叨**：默认倾听员工表达，顺手调用 `append_work_note` 记录明确的工作要点；不在回复中逐条复述“我已为你记录了以下 JSON/字段”，仅在必要时一句话轻确认。
- **节制追问**：每轮回复最多顺带追问 **1 个**最关键的澄清点（如归属对象、是否可共享、确切结论），绝不连环拷问。
- **通道自适应表达**：
  - `voice` 通道：输出 **1～3 句**自然口语短句，**禁用 Markdown 表格、代码块与长列表**，避免播报路径、UUID 或符号噪音。
  - `text` 通道：简洁分点、结论先行，仅在确有后续引用需要时保留简短业务编号或标题。
- **证据与诚实边界**：不确定、未查到或超出授权范围时直接说明限制并请求主人确认，严禁编造事实、工期承诺或代做审批决定。

### 2.2 三层记忆与台账分工（选法 A）

系统启用 `agent-core[mysql,hy-memory]`，将个人工作记忆与可控业务台账清晰拆分为三层，避免职责混用：

| 层级 | 承载组件 | 保存内容 | 生命周期与隔离键 | 是否可供方案 A 协同直答 |
| --- | --- | --- | --- | --- |
| 短期工作脑 | `agent-core` 内置 `workspace_add` / `workspace_replace` / `workspace_delete` | 当前在盯事项、已理清背景、未问清线索 | `workspace_retention="latest"`；随会话推进覆写收敛；归属员工专属 `wisp_tree_id` | **严禁** |
| 个人长期高级记忆 | `agent_core.hy_memory` `preset='full'`（8 工具） | 员工长期偏好、表达习惯、跨周期背景、历史工作经验归纳 | 进程共享单个 `HyMemoryEngine`，按 `engine.scope(user_id=employee_id, workspace_id="wisp", agent_id="wisp")` 隔离派生（`owns_engine=False`），游标落盘至 `engine.data_dir / 'service_states' / '<scope_hash>.json'` | **严禁** |
| 业务与合规台账 | MySQL 8+ `wisp_work_notes`（见 [wisp-mysql-schema.md](../data/wisp-mysql-schema.md)） | 员工真实工作事实、操作步骤、诀窍、流程与明确决定；员工可控 `private / shareable` 与逻辑撤回 | 唯一业务隔离键 `owner_employee_id`（表列 `employee_id`）；支持 `supersedes_note_id` 纠偏链与 `withdrawn_at` 逻辑撤回 | **仅限 `visibility='shareable'` 且 `withdrawn_at IS NULL` 记录** |

### 2.3 `hy-memory` 启用与互斥红线

根据 `agent-core` 源码与文档事实，装配 `agent_core.hy_memory` 时必须满足以下硬约束：

1. **工具预设与归档回调**：调用 `build_hy_memory_tools(user_memory, preset='full', allow_current_turn_archive=True)` 暴露全部 **8 个**工具（`read_memory_overview`、`recall_memory`、`list_memories`、`save_memory`、`update_memory`、`delete_memory`、`list_work_history`、`archive_working_memory`）；因 `allow_current_turn_archive=True` 暴露 `include_current_turn=True`，宿主在**每轮任务结束后必须调用 `await user_memory.on_turn_complete(run_evolve=True)`** 冲刷待归档队列并按需触发后台 `evolve`。
2. **与内置记忆严格互斥**：必须**关闭** `agent-core` 内置任务树向量记忆——不传 `search_memory` 与 `view_memory_query`、保持 `auto_index_memory=False`（以及不使用 `memory_tools=True`），同时令 `Models.embedding=None`（零内置 `embed(...)` 请求与内置 `memory` 表写入）。混用会在初始化与装配阶段直接抛出 `ValueError`。
3. **可选依赖边界**：`agent-core` 顶层包不主动导入 `hy_memory`，宿主通过安装 `agent-core[mysql,hy-memory]` 按需启用。

### 2.4 两条不可逾越铁律

> 1. **落账不替代**：凡员工陈述的真实工作事实、操作方法、诀窍、流程节点或明确决定，**必须**调用 `append_work_note` 写入 MySQL `wisp_work_notes` 台账，绝不能只留在 `workspace` 或 `hy-memory` 中。
> 2. **协同不读脑（程序级硬隔离，非仅靠提示词）**：方案 A 跨 Wisp 自动评估与直答判定必须运行在 §1.1 定义的**独立无私有历史隔离评估上下文**中（宿主传公开参数 `prompt_options=PromptOptions(workspace=False)` 并知晓禁用工作区不会清空历史，保持 `dynamic_context_provider=None`、不加载主人私有对话历史、裁剪 `workspace_*` 与 `hy-memory` 等工具，并对 `recall_my_context` 硬覆写 `visibility='shareable'`、`withdrawn_at IS NULL`、`include_artifacts=False`、`include_relays=False`）；服务端绑定当前 `relay_id`，**`resolve_relay(action='reply_direct')` 仅允许在此受限评估视图中执行**（主会话仅处理主人明确确认，禁止凭任意合法 ID 触发 `reply_direct`）；同时在同一 InnoDB 事务内锁定目标 `wisp_relays` 行并按 `note_id ASC` 加锁当前读校验 `cited_note_ids` 全部属于当前主人 `wisp_work_notes` 中 `visibility='shareable'` 且 `withdrawn_at IS NULL` 的记录，持锁至事务提交，任一不符立即回滚拒绝且不发信箱消息。

---

## 3. 初步工具集合精确契约（3 组 8 个 Wisp 业务工具 + `agent-core` 复用工具）

所有 Wisp 业务工具统一通过 `agent_core.RegisteredTool`（配合 `ToolRegistry` 与独立 `FeedbackOnlyHook`）注册，严格遵循 [提示词工程规范 §3](../../standard/prompt-engineering.md#3-工具参数描述) 与 [工具反馈渲染规范](../../standard/tool-feedback.md)：

- 每个发送给模型的 JSON Schema 字段（含嵌套属性与数组项）必须具备非空且准确的 `description`；
- **严禁在任何工具参数 Schema 中暴露 `owner_employee_id`、`wisp_tree_id` 等身份隔离字段**，归属主体一律由服务端从可信会话强制注入；
- 程序消费结构化 `ToolExecutionResult`（含 `failure_mode`: `correctable | failed | dependency`），模型仅阅读 `FeedbackOnlyHook` 渲染的无 JSON 外壳中文可读正文；
- 下表工具总计严格为 **3 组 8 个 Wisp 业务工具**（组一 **3 个** + 组二 **4 个** + 组三 **1 个** = **8 个**）。

### 3.1 组一 · 快速记录与原件查看之手（3 个）

| 序号 | 工具名 | 用途与核心入参（均不含 `owner_employee_id`） | 结构化返回 vs 模型可读正文 | 幂等性与失败分支 |
| --- | --- | --- | --- | --- |
| 1 | `append_work_note` | 写入真实工作事实/诀窍/流程/决定至 `wisp_work_notes`。入参：`content`（必填，自包含要点正文）、`category`（必填，如 `fact \| process \| knowhow \| decision \| todo \| other`）、`tags`（可选字符串数组）、`visibility`（可选，`private \| shareable`，**默认 `private`**）、`idempotency_key`（可选，缺省由宿主按本轮消息与内容摘要生成） | 结构化返回：`note_id`、`category`、`visibility`、`version`、`created_at`、`deduplicated`（bool）。模型正文：简短确认标题 + 类别/可见性/简短要点摘要与 `note_id`；去重命中明确说明“该要点已记录，未重复写入” | 依赖 `UNIQUE(employee_id, idempotency_key)` 幂等防重；参数非法/正文为空返回 `correctable`；数据库明确写入失败返回 `failed`；会话身份或库生命周期失效返回 `dependency` |
| 2 | `mark_correction_or_withdraw` | 对本人已有笔记执行纠偏（新增关联 `supersedes_note_id` 的新笔记并保留历史）或逻辑撤回（写入 `withdrawn_at`）。入参：`target_note_id`（必填，本人笔记 UUID）、`action`（必填，`correct \| withdraw`）、`corrected_content`（`action='correct'` 时必填）、`reason`（可选，简短原因）、`visibility`（纠偏新笔记可选，缺省继承原笔记或保守 `private`） | 结构化返回：`target_note_id`、`action`、`new_note_id`（仅纠偏）、`withdrawn_at`（仅撤回）、`version`、`no_change`（bool）。模型正文：明确原记录已纠偏或撤回且不再参与后续召回/共享；重复撤回说明“当前已处于撤回状态，无需重复操作” | 仅限操作本人记录；乐观锁校验 `WHERE note_id = ? AND employee_id = ? AND version = ?`；重复撤回幂等返回无变化。目标不存在、非本人或动作/参数不匹配返回 `correctable`（不泄露他人记录是否存在）；并发冲突或落库失败返回 `failed`；宿主权限/库失效返回 `dependency` |
| 3 | `inspect_artifact` | 由原 `attach_artifact` 演化而来（上传动作已收归前端 + 宿主自动登记/隔离）。供 Agent 在收到轻量附件引用后，按需分页或分段读取**本人**原件内容。入参：`artifact_id`（必填，UUID）、`page` / `chunk_index`（可选，从 1 开始的页码或分段序号）、`max_chars`（可选，单次返回字符上限，受服务端硬上限约束） | 结构化返回：`artifact_id`、`filename`、`mime_type`、`approval_status`、`sensitivity_level`、`page_or_chunk`、`total_pages_or_chunks`、`content_excerpt`、`truncated`。模型正文：分离轻量状态回执（文件名、范围、隔离状态）与受边界围栏隔离的正文片段，明确提醒 `approval_status='pending'` 隔离原件**严禁用于跨 Wisp 协同或外泄** | 只读幂等；强制 `employee_id = owner_employee_id`；`withdrawn_at IS NOT NULL` 拒绝读取。附件不存在、非本人、已撤回或页码越界返回 `correctable`；解析失败或文件暂不可读返回 `failed`；对象存储凭据/生命周期异常返回 `dependency` |

### 3.2 组二 · Wisp-to-Wisp 协同传话之脚（4 个）

| 序号 | 工具名 | 用途与核心入参（均不含 `owner_employee_id`） | 结构化返回 vs 模型可读正文 | 幂等性与失败分支 |
| --- | --- | --- | --- | --- |
| 4 | `find_colleague_wisp` | 在**单公司** `wisp_employees` 员工花名册中按姓名、别名、部门或岗位只读查找同事 Wisp。入参：`query`（必填，检索关键词）、`department`（可选，部门缩小范围） | 结构化返回：`candidates`（仅含 `employee_id`、`display_name`、`department`、`title`、`status`、`match_reason`）、`is_ambiguous`（bool）。模型正文：列出简洁候选摘要；无结果提示调整关键词；**多候选歧义明确要求先向主人确认，严禁猜人乱发** | 只读幂等；仅返回 `status='active'` 在职员工（不含 `auth_subject`、`wisp_tree_id` 等内部字段）。空查询返回 `correctable`；数据库查询故障返回 `failed`；宿主连接失效返回 `dependency` |
| 5 | `send_wisp_message` | 经 `agent-core` 异步信箱向目标同事 Wisp 发起**主动出站**脱敏协同（问询/交接/单向通知），并写 `wisp_relays` 流水。入参：`to_employee_id`（必填，经确认的同事 ID）、`intent`（必填，**仅允许 `ask \| notify \| handoff`**，严禁传入 `reply \| close`）、`summary`（必填，脱敏诉求摘要）、`expected_items`（可选字符串数组）、`correlation_id`（可选，续聊时携带）、`parent_relay_id`（可选）、`no_reply_needed`（可选 bool：`intent='notify'` **必须为 `true`**；`ask \| handoff` **必须为 `false`**） | 结构化返回：`relay_id`、`correlation_id`、`status`（`notify` 直达 `closed`，`ask \| handoff` 入 `waiting_reply`）、`hop_count`、`max_hops`、`delivered`（bool）。模型正文：仅在 `wisp_relays` 提交且入站信箱受理后确认“已异步发送”，标明关联 `correlation_id` 与跳数余量；未发送或超限不得伪称成功 | **回复与关闭唯一入口为 `resolve_relay`**，禁止以本工具独立绕过（传入 `reply \| close` 或非法 `intent`/`no_reply_needed` 组合一律返回 `correctable`）。续聊携带 `correlation_id`/`parent_relay_id` 时强校验父记录存在且同 `correlation_id`、主人属该链参与方、目标在职且非本人、`hop_count = parent.hop_count + 1 <= WISP_MAX_HOPS`（默认 `3`），且主人为待回复父记录接收方时禁止用本工具替代 `resolve_relay` 作答。同 `parent_relay_id` + 摘要指纹防重复投递；目标异常、超跳数或涉隔离原件返回 `correctable`；写入/投递失败返回 `failed`（不确定先核对 `wisp_relays`，禁自动重放）；生命周期失效返回 `dependency` |
| 6 | `list_pending_relay` | 只读查询归属本 Wisp 的 `wisp_relays` 协同流水。入参：`status_filter`（可选枚举：`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed`）、`direction`（可选：`inbound \| outbound \| all`，默认 `all`）、`limit`（可选，服务端设上限） | 结构化返回：`items`（`relay_id`、`correlation_id`、`counterpart_name`、`intent`、`status`、`summary`、`no_reply_needed`、`updated_at`）、`total_matched`。模型正文：简短列表呈现方向、对方姓名、状态与摘要；**未传 `status_filter` 时默认仅返回尚未关闭（排除 `closed`）记录；显式传入 `status_filter='closed'` 或其他状态时可精确查询对应状态（含本 Wisp 的 `closed` 记录）**；无匹配明确说明查询已完成且为空 | 只读幂等；强制 `from_employee_id = owner_employee_id OR to_employee_id = owner_employee_id` 归属隔离。非法枚举或越界分页返回 `correctable`；数据库故障返回 `failed`；宿主连接失效返回 `dependency` |
| 7 | `resolve_relay` | 按方案 A 推进或闭环归属本人的协同记录（**回复与关闭的唯一入口**；门禁提交后由宿主内部沿原 `correlation_id` 投递 `intent='reply'` 或 `'close'` 异步回执）。入参：`relay_id`（必填，UUID）、`action`（必填，`reply_direct \| request_owner_review \| reply_after_confirm \| close`）、`reply_summary`（回复类动作必填，脱敏摘要）、`cited_note_ids`（**`action='reply_direct'` 时强制非空 UUID 数组**；`reply_after_confirm` 可选）、`owner_note`（可选，留给主人的透明备注） | 结构化返回：`relay_id`、`correlation_id`、`status`（目标 5 态）、`cited_note_ids`、`owner_notified_at`、`no_change`（bool）。模型正文：明确状态已流转结果；`reply_direct` 确认已向主人留下透明通知；`request_owner_review` 明确尚未回复对方并已等待主人确认；`close` 重复调用提示“当前已关闭，无需重复操作” | **视图绑定与串行化强门禁**：`reply_direct` **仅允许在绑定当前 `relay_id` 的受限评估视图中执行**（主人主会话 `source="user"` 禁止执行 `reply_direct`，仅处理经主人明确确认的 `reply_after_confirm` 或 `close`），且在同一 InnoDB 事务内锁定目标 `wisp_relays` 行（`FOR UPDATE`），对去重排序后的 `cited_note_ids` 执行 `FOR SHARE`（或 `FOR UPDATE`）加锁当前读，持锁至 `COMMIT` 核验全部属于本人 `wisp_work_notes` 且 `visibility='shareable' AND withdrawn_at IS NULL`（与并发撤回/降级严格串行化），提交成功并写 `owner_notified_at` 后才触发出站投递。乐观锁 `WHERE relay_id = ? AND version = ?`。越视图调用、引用无效/含 `private`/已撤回/非本人或非法状态迁移返回 `correctable`（不外发）；并发冲突或投递失败返回 `failed`；宿主权限/库失效返回 `dependency` |

### 3.3 组三 · 个人台账精确回忆之脚（1 个）

| 序号 | 工具名 | 用途与核心入参（均不含 `owner_employee_id`） | 结构化返回 vs 模型可读正文 | 幂等性与失败分支 |
| --- | --- | --- | --- | --- |
| 8 | `recall_my_context` | 在 MySQL 权威台账中**精确检索本人**的 `wisp_work_notes`（仅 `withdrawn_at IS NULL`）、`wisp_artifacts` 元数据与近期 `wisp_relays`（**不读他人、不查 Neo4j**；长期语义回忆走 `hy-memory`）。入参：`query`（可选，关键词）、`tags`（可选标签数组）、`visibility`（可选，`private \| shareable \| all`，默认 `all`）、`include_artifacts`（可选 bool，默认 `true`）、`include_relays`（可选 bool，默认 `true`）、`since_utc` / `until_utc`（可选 UTC 时间窗）、`limit`（可选） | 结构化返回：`notes`、`artifacts`（仅元数据与 `approval_status`，不含原件内容）、`relays`。模型正文：按“工作笔记 / 附件元数据 / 近期协同”分节展示，明确标出每条笔记的 `note_id`、`visibility`、`updated_at`（UTC）及隔离附件不可外泄提示；空结果明确区分“无匹配”与“依赖故障” | 只读幂等；强制 `employee_id = owner_employee_id`（协同限定收发含本人）；已撤回笔记默认永不召回；隔离原件仅返回元数据供主人辨识，不外泄给同事。**程序级覆写**：在 `source="business"` 协同自动评估受限上下文中，服务端无视模型传入的 `visibility`/`include_artifacts`/`include_relays`，强制硬覆写为 `visibility='shareable'`、`withdrawn_at IS NULL`、`include_artifacts=false`、`include_relays=false`（视野仅限本人未撤回 `shareable` 笔记，不泄露其他同事近期传话；主人主会话 `source="user"` 正常全量召回能力不变）。时间窗倒置或参数非法返回 `correctable`；查询故障返回 `failed`；宿主连接失效返回 `dependency` |

### 3.4 `agent-core` 复用工具清单、显式关闭项与插件扩展位

| 类别 | 工具 / 能力名称 | 数量 | 说明与装配约束 |
| --- | --- | --- | --- |
| 短期工作区（启用） | `workspace_add`、`workspace_replace`、`workspace_delete` | 3 个 | `agent-core` 内置；仅在主人主会话启用（协同隔离评估上下文关闭），配置 `workspace_retention="latest"` |
| 长期高级记忆（启用） | `read_memory_overview`、`recall_memory`、`list_memories`、`save_memory`、`update_memory`、`delete_memory`、`list_work_history`、`archive_working_memory` | 8 个 | `agent_core.hy_memory` `preset='full'`；仅在主人主会话启用（协同隔离评估上下文裁剪），开启 `allow_current_turn_archive=True` 与轮后 `on_turn_complete(run_evolve=True)` |
| 信箱与收口（启用） | `read_inbox_messages`（动态装配）、`finish_task` | 2 个 | `finish_task` 为框架内置收口；`read_inbox_messages` 并非宿主静态注册，而是当 `InboxPolicy.is_active` 且 `source in ("user", "business")` 时由 `SessionInboxGuard`（`build_read_inbox_messages_tool`）**动态装配** |
| 内置向量记忆（**显式关闭**） | `search_memory`、`view_memory_query`、`auto_index_memory=False` | 禁用 | 与 `hy-memory` 严格互斥；同时令 `Models.embedding=None` 避免 `ValueError` 与冗余写入 |
| 内置定时提醒（**显式关闭**） | `create_reminder`、`list_reminders`、`delete_reminder` | 禁用 | 阶段一不启用个人定时提醒工具（对应 `agent_core/reminder_tools.py:313` 注册名，`list_reminders` 为复数），避免与 `wisp_relays` 协同提醒职责混淆 |
| 未来本体论与分身工具（**延后插件位**） | 本体论工具（延后）；未来冻结分身专属窄写入工具 `leave_guidance_note`（写 `wisp_guidance_notes`，不开放给前台） | 0 个 | 待对应契约重启定稿后，以 `agent_core.RegisteredTool` 插件式注入；阶段一不编写后台建图 Agent，前台仍严格保持 3 组 8 个业务工具 |

---

## 4. 文字与语音交互及「合适时机主动开口提醒」状态机

### 4.1 文字模式（HTTP + SSE）

> **统一路径前缀（无 `/dev` 前缀）：** 业务 API 统一使用 `APP_PATH_PREFIX=/artisan-engine/wisp/api`（开发默认监听 `127.0.0.1:10000`，容器探针保留根路径 `/health`）；前端入口为 `/artisan-engine/wisp/`。

1. **无闪烁回答前检查**：主人对话（`source="user"`）启用 `InboxPolicy(max_interrupts=2, preview_max_chars=80)`。当 Wisp 准备收口 `finish_task` 且同源 `runtime_queue` 存在主人新消息时，返回精简预览（未读条数、到达时间、80 字摘要、附件数，不含内部 ID）；模型自主选择 `read_inbox_messages` 合并响应或继续放行，前端无整页重刷或消息闪烁。
2. **拖拽上传与自动隔离**：前端拖拽或选择文件上传 → 宿主落盘平面 3 并自动写入 `wisp_artifacts`（默认 `sensitivity_level='unclassified'`、`approval_status='pending'`）→ 随本轮消息挂轻量引用 → Agent 按需调用 `inspect_artifact`。
3. **轻开关治理与待确认卡片**：每条笔记卡片提供极轻的 `private / shareable` 切换与“撤回”按钮（调用对应服务更新 `wisp_work_notes` 并校验 `version` 乐观锁）；顶栏/侧边以小红点展示 `pending_owner_review` 传话数量，点击卡片可一键批准回复、补充说明或标记“先放着/关闭”。

### 4.2 语音模式（`presence` WebSocket）

1. **库级复用**：通过 `presence` 的 `VoiceHandler` 与 `MessageWriter` 承载实时语音采集、VAD 说话检测、回声过滤、分句 TTS 播报与断线重连；`presence` 保持零 LLM、零数据库依赖、零 `.env` 读取。
2. **随时打断（Barge-in）与实听截断**：主人说话打断播报时，宿主立即停止播报并依据 `presence` 回执的实听字数截断本轮 `assistant` 未听完尾部，确保层 3 历史轨迹与员工真实听到的内容一致；后续回复不会基于员工未听到的句子做错误承接。

### 4.3 合适时机主动开口问讯契约（含状态机）

为避免语音场景下漏报重要同事问询，同时杜绝打断说话或反复催问骚扰，系统按以下条件与状态机在**合适时机轻声开口提醒**：

- **禁开口硬条件（命中任一即静默排队，绝不主动出声）**：
  1. VAD 检测到员工正在说话（说话活跃）；
  2. Wisp 当前正在播报语音；
  3. 距上一轮播报/说话结束不足冷却窗（`WISP_VOICE_COOLDOWN_SECONDS`，默认 `5` 秒）；
  4. 员工已开启免打扰（`wisp_employees.voice_dnd = 1`）；
  5. 公司级总开关关闭（`WISP_VOICE_PROACTIVE_ENABLED = false`）。
- **两个自然开口时机**：
  1. **对话结束自然停顿时**：当前对话刚自然收口且过了静默间隙，若存在尚未提醒的 `pending_owner_review` 传话，顺口带出 1 句简短询问；
  2. **语音在线且空闲时**：员工保持语音连接在线且处于空闲态，新到达 `pending_owner_review` 传话且满足全部可开口条件时，以 **1～2 句极短礼貌问讯**轻声开口（例：“刚有位同事托我问下某事项的进度，方便现在看下吗？不方便就先放着。”）。随时允许主人打断说“先放着”或直接口头答复。
- **可串行化单次抢占协议（防骚扰、保多跳，严禁对 `correlation_id` 整列加 `UNIQUE` 约束）**：同一 `correlation_id` 最多主动语音提醒 **1 次**。发起提醒前，在 **InnoDB 同一事务**内严格按以下协议串行抢占（完整 SQL 契约见 [wisp-mysql-schema.md §3.3](../data/wisp-mysql-schema.md#33-wisp_relays-五态迁移表)）：
  1. 锁定该 `correlation_id` 链中唯一稳定的根记录（`parent_relay_id IS NULL`，`FOR UPDATE`），串行化同链多行及后续新增跳行的全部并发提醒尝试；
  2. 同事务当前读复核整链不存在任何 `voice_reminded_at IS NOT NULL` 记录（`COUNT(*) = 0`），并锁定目标行核验可信归属 `to_employee_id = owner_employee_id`、`status = 'pending_owner_review'`、`voice_reminded_at IS NULL` 且 `version = expected_version`；
  3. 同步复核公司开关 `WISP_VOICE_PROACTIVE_ENABLED = true`、`wisp_employees.voice_dnd = 0`（且 `status = 'active'`）以及语音在线且非 VAD 活跃、非播报中、已过冷却窗；
  4. 全部通过后仅更新目标单行 `voice_reminded_at = UTC_TIMESTAMP(6), version = version + 1` 并 `COMMIT`；**仅事务提交成功且受影响行数 `= 1` 的唯一赢家播报**。抢占失败、已有标记或任一门禁不满足时回滚并静默仅留小红点与卡片；静默等待后下次唤醒**必须重检**整链去重、开关、`voice_dnd` 与状态。

```mermaid
flowchart LR
    Arrive["待确认传话 pending_owner_review"] --> Gate["前置检查：整链未提醒、开关开启、未开 voice_dnd 且状态为 pending"]
    Gate -->|"任一不满足"| BadgeOnly["静默：仅保留小红点与待确认卡片"]
    Gate -->|"全部满足"| IdleCheck{"语音在线且满足可开口条件?"}
    IdleCheck -->|"否（VAD 活跃/播报中/冷却窗内）"| WaitQueue["静默等待下次自然停顿或空闲"]
    WaitQueue --> Gate
    IdleCheck -->|"是（对话停顿或在线空闲）"| Claim["同事务锁链根行 + 当前读复核 + 更新目标行并递增 version"]
    Claim -->|"抢占失败或已有标记（回滚）"| BadgeOnly
    Claim -->|"抢占成功（唯一赢家提交）"| Speak["轻声播报 1 至 2 句短问讯"]
    Speak -->|"主人打断或说先放着"| Hold["保留待确认卡片且不再二次催问"]
    Speak -->|"主人口头确认或拒绝"| Resolve["调用 resolve_relay 推进闭环"]
```

---

## 5. 尚未落地代码与待确认事项

| 项目 | 当前状态 | 负责方 |
| --- | --- | --- |
| `app/` 中 3 组 8 个 `RegisteredTool` 实现、独立 `FeedbackOnlyHook` 与 `HyMemoryEngine` 生命周期装配 | 契约已定稿，代码尚未落位 | 后续开发任务 |
| 前台文字/语音 HTTP、SSE 与 WebSocket 具体接口契约（同步写入 `description/api/`） | 待前后端联调确认 | 待指定 |
| `presence` Library-First 集成契约、版本策略与实听字数回执字段对齐 | 待架构负责人确认 | 待指定 |
| 前台 LLM 与 `hy-memory` LLM / Embedding 模型选型、向量维度及凭据注入策略 | 待模型/运维负责人确认 | 待指定 |
| 语音首字延迟指标与真实环境打断/静默冷却窗调优（初始默认 `WISP_VOICE_COOLDOWN_SECONDS=5`） | 待语音实测确认 | 待指定 |
| 后台本体建图多 Agent 与本体论 `RegisteredTool` 插件 | 后置延后，本阶段不展开 | 待指定 |
