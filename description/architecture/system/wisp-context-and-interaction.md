# 前台个人 Wisp 上下文、交互与工具精确契约

> **文档状态说明：** 本契约细化 `灵犀（Wisp）后端服务`（`wisp-be`）阶段一「前台个人 Wisp」的上下文装配、角色人格、三层记忆与台账分工、3 组 16 个业务工具精确契约（主视图默认 29 静态 + 1 动态 = 30 函数；开启 Forge 双工具 `artisan_conch` + 静默 `report_user_need` 时 31 静态 + 1 动态 = 32 函数）以及文字/语音主动提醒状态机。文中严格区分：
>
> - **已确认架构决策**：单公司独立部署（无 `wisp_tenants` 与阶段一冗余 `tenant_id`，唯一隔离键为服务端可信注入的 `owner_employee_id`）；三层记忆与台账采用**选法 A**（`workspace_*` + `agent_core.hy_memory` `preset='full'` + 个人 Markdown 工作笔记文件系统 `DATA_DIR/work_notes/<employee_id>/<relative_path>` 与 MySQL 20 列轻索引表 `wisp_work_notes`）并严守「落账不替代 + 协同不读脑」两条铁律；`hy-memory` 开启 `allow_current_turn_archive=True` 并由宿主每轮后调用 `await user_memory.on_turn_complete(run_evolve=True)`，同时强制关闭内置 `search_memory` / `view_memory_query` / `auto_index_memory=False` 且 `Models.embedding=None`；依赖锁定 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（补齐 `pymupdf`/`Pillow` 支撑原生 `PDFViewer`）；3 组 16 个 Wisp 业务工具统一经 `agent_core.RegisteredTool`、`ToolRegistry` 与 `FeedbackOnlyHook` 注册（组一 **10 个** = 6 个个人 Markdown 笔记工具 `list_work_notes` / `read_work_note` / `create_work_note` / `edit_work_note` / `manage_work_note` / `search_work_notes` + 4 个原件工具 `list_public_artifacts` / `inspect_artifact` / `manage_my_artifact` / **`view_artifact_pdf`**；组二 5 个；组三 1 个 `recall_my_context` 及 `app/agent/employee_finder/` 双层候选集收窄），主视图默认 **29 静态 + 1 动态（`read_inbox_messages`）= 30 函数**，开启 `WISP_MCP_CONCH_ENABLED=true` 时仅前台个人 Wisp 额外挂载匠擎工坊 Forge 双工具 **`artisan_conch`** + 静默 **`report_user_need`**（**31 静态 + 1 动态 = 32 函数**，详见 [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](../../capability/infrastructure/mcp-conch-integration.md)）；方案 A 受限评估器保持 **3 定制 + `finish_task` = 4**（受限 `recall_my_context` 轻索引、`read_shareable_work_note` 硬锁 `shareable` 只读、受限 `resolve_relay`，严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`）；后台冻结分身 `read_owner_work_notes` 轻目录 + 新增 `inspect_owner_work_note`（严守 `cutoff_at`，可写 **7 定制 / 11 总计**、只读矿工 **6 定制 / 10 总计**，不装配上述 3 工具）；策略默认 `WISP_WORK_NOTE_MAX_BYTES=524288`、`WISP_WORK_NOTE_READ_MAX_LINES=200`、`WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500`；原件采用双轨存储（原件恒存 `DATA_DIR/artifacts/`，`GET /artifacts/{id}/download` 与 `show_artifact` 100% 恒发原件；开启自动转换时惰性落盘渲染 PDF `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`；`DELETE` 与渲染服务多层协调删净双轨文件防孤儿 PDF；`visibility` 默认 `private` 隐藏，本人切 `shareable` 公开）；`resolve_relay` 直答强校验 `cited_note_ids` 与 `cited_artifact_ids` 至少一项非空；语音支持合适时机轻声开口提醒与 `voice_reminded_at` 单次去重。
> - **尚未落位代码 / 待确认项**：本文为架构与契约设计文档，尚未在 `app/` 中编写对应代码，也不涉及后台本体构建多 Agent 逻辑或本体论写入工具。前端 API / WebSocket 细则、`presence` 集成契约与版本策略、前台 LLM 及 `hy-memory` LLM/Embedding 模型与维度选型、以及语音首字延迟指标仍待后续确认。

---

## 1. 单公司前提与上下文 5 层装配契约（吃满 Prefix Cache）

阶段一采用**单公司独立部署**形态：一套 `wisp-be` 实例仅服务一家公司，彻底移除 `wisp_tenants` 与首版业务表、业务工具中的 `tenant_id` 冗余。系统内唯一业务隔离键为服务端从可信认证会话解析并强制注入的 `owner_employee_id`；公司级运行策略（最大跳数、语音主动提醒总开关、冷却窗、默认敏感定级等）收口至应用配置与 `.env`。

为在长会话中最大化复用推理服务端 Prefix Cache，并遵守 [多轮 Agent 上下文与记忆管理规范](../../standard/agent-context-management.md) 与 [提示词工程规范](../../standard/prompt-engineering.md)，下表定义前台个人 Wisp 的 **5 层逻辑职责分工**：

| 层级 | 对应机制 / API | 注入内容 | 缓存与生命周期约束 | 严禁内容 |
| --- | --- | --- | --- | --- |
| 层 1：稳定系统前缀 | `role` + `PromptOptions` | 通用角色人格、表达准则、工具边界、两条铁律与工作区规范 | **字节级恒定**，会话生命周期内不改写，置于请求最前以吃满 Prefix Cache | 动态时间、待办条数、同事花名册、内部运行 ID、节点编号、拓扑信息 |
| 层 2：短期工作脑 | `agent-core` 内置 `workspace_add` / `workspace_replace` / `workspace_delete` | Agent 当前在盯事项、已理清线索、尚未问清的 1 个澄清点 | 配置 `workspace_retention="latest"`，仅保留最新一份工作区快照，避免历史旧稿堆积 | 替代 `wisp_work_notes` 充当正式事实台账；混入他人隐私或未经脱敏原件 |
| 层 3：持久历史轨迹 | `agent-core` `MySQLStorage`（`records` 表） | 经校验的对话与工具交互对；超预算时自动 FIFO 压缩为摘要 | 上下文窗口由 `LLM_CONTEXT_WINDOW_TOKENS`（默认 `1000000` 即 1M，配置层强校验 `> 8192`）与 `LLM_MAX_COMPLETION_TOKENS`（默认 `16000`；`entrance` 下强校验 `1~16000` 且始终 `< context_window_tokens`）经 `RuntimeSettings` 统一注入共享 `AgentRuntime`，按原生分词器（`LLM_TOKEN_COUNTER_MODE=gateway` 复用 `/v1/tokenize`）核算预算并预留输出容量；**语音被打断（Barge-in）时按 `presence` 回执的实听字数截断未听完尾部** | 未校验通过的半成品、内部调度状态、被清理后仍回灌的临时纠错噪音 |
| 层 4：每任务一次只读动态快照 | `dynamic_context_provider` | 主人姓名、部门、岗位、当前通道（`text` 或 `voice`）、`pending_owner_review` 待确认传话极简条数与标题列表、`voice_dnd` 免打扰态（**已彻底剥离 `[提示-N]`，Guidance Box 改为 `agent-core` 原生 `RequestGuidance` 临时 `<system-guidence>` 注入**） | 由 `dynamic_context_provider` 在**每个任务启动时调用一次**生成只读数据块，不进入历史前缀，避免破坏前缀缓存；每次调用先清空前序 `_ACTIVE_GUIDANCE_SNAPSHOT` 槽位绑定；`source="business"` 受限协同评估上下文保持 `dynamic_context_provider=None` | 待确认传话全文正文、员工邮箱/凭据、任何内部运行 ID 或追踪标识（含 `relay_id`、`correlation_id`、`guidance_id`、`wisp_tree_id`、`task_id` 等）、旧 `[提示-N]` 小纸条文本 |
| 层 5：附件轻量引用与双轨输入 | 宿主上传登记 + `AttachmentReference`（媒体）+ `supplemental` 数据块 + `source` 分轨 | 当前轮上传附件的轻量引用（`artifact_id`、`filename`、`mime_type`、`size_bytes`、`visibility` 与极简渲染阅读状态标签）；主人输入或同事 Wisp 协同消息 | 文本/办公文档与扩展元信息及渲染阅读状态经 `supplemental` 数据块轻量注入；图片/音频/视频媒体件同步绑定 `agent_core.AttachmentReference(type, file_id)`（`file_id` 与 `artifact_id` 一致）；非纯文本/带版式原件按需调 `view_artifact_pdf` 逐页视觉查看（旧页经 `FoldableToolContent` 自动折叠省 Token） | 将附件全文或 Base64 直接灌进上下文；跨源合并 `user` 与 `business` 消息 |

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
   - **协同自动评估与直答判定（禁止只靠提示词）**：入站协同消息的自动评估不在主人 `wisp_tree_id` 主会话中运行，而是在 `agent-core` `AgentRuntime` 上以**独立无私有历史的隔离评估上下文/受限视图**执行：宿主调用公开参数 **`prompt_options=PromptOptions(workspace=False)`**（`AgentRuntime.create/restore` 仅接受 `prompt_options` 公开入参，`include_workspace=False` 只是 `agent.py` 内部解析结果，并非公开参数；且**禁用工作区不会清空历史**，故必须使用独立无私有历史的受限上下文，不加载 `wisp_tree_id` 私有历史），并显式保持 **`dynamic_context_provider=None`**（禁止借主人待办快照注入无关传话或待确认标题）。其 `ToolRegistry` **程序级裁剪**掉 `workspace_*`、`hy-memory`（8 工具）、`list_public_artifacts`、`inspect_artifact`、`manage_my_artifact`、`view_artifact_pdf`、`artisan_conch`、`report_user_need` 以及全部 6 个常规笔记读写工具，**仅暴露 3 个定制受限工具 + `finish_task` = 4**：受限 `recall_my_context`（硬覆写 `visibility='shareable'`、`withdrawn_at IS NULL`、`include_relays=False`，仅返本人未撤回 `shareable` 笔记轻索引与可选本人未删除公开 `shareable` 原件元数据且原件零读盘）、`read_shareable_work_note`（硬锁 `visibility='shareable'` 且 `withdrawn_at IS NULL` 只读读取本人 Markdown 笔记正文）与绑定当前 **`relay_id`** 的受限 `resolve_relay`。**`resolve_relay(action='reply_direct')` 仅允许在此受限视图中执行**（`cited_note_ids` 与 `cited_artifact_ids` 至少一项非空；同事务按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加 `FOR SHARE` 锁校验直至提交；`request_owner_review` / `close` 携带非空 `cited_artifact_ids` 一律在幂等快路径前硬拒绝；主人主会话 `source="user"` 禁止执行 `reply_direct`，仅处理经主人明确确认的 `reply_after_confirm` 或 `close`，同时保持主人正常 `recall_my_context` 能力不变）。
2. **附件轻量引用、双轨渲染与双通道对齐**：
   - 核对 `agent-core` 真实模型，`agent_core.AttachmentReference` 原生仅承载 `type`（`images` / `audio` / `video`）与 `file_id`（小写带连字符 UUID）两字段。
   - 因此，前端上传文件后由宿主将原始原件恒落盘 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>` 并写入 MySQL `wisp_artifacts`（默认 `visibility='private'` 隐藏；迁移 `010-artifact-rendered-pdf.sql` 新增 10 个渲染元数据列）；若开启 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true`（且非被拦截的 `sensitive` 原件），宿主经 `artisan_conch`（`caller_app="wisp-ingest"`）转换为标准可读 PDF 并惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`；媒体件可同时挂载 `AttachmentReference(type=..., file_id=artifact_id)`，而 PDF/办公文档/文本等原件元信息及极简渲染阅读状态标签（如已转标准 PDF 页数及 `view_artifact_pdf` 提示 / 转换中 / 纯文本 `inspect_artifact`）由宿主经每轮 `supplemental` 数据块轻量注入模型上下文。Agent 查阅纯文本/Markdown 时调用 `inspect_artifact`，查阅非纯文本或带版式/图文原件时调用 `view_artifact_pdf` 逐页视觉查看；对外弹卡（`show_artifact`）与下载（`GET /artifacts/{id}/download`）**100% 恒发原件**。
3. **数据隔离防注入**：
   - 主人资料、动态快照、附件名与同事传话正文一律作为分隔数据块注入，绝不将外部文本或用户输入中的指令词句提升为 `system` 角色。
   - 临时纠错轨迹遵循 [多轮 Agent 上下文与记忆管理规范](../../standard/agent-context-management.md#2-单轮校验与清理协议)：工具参数/业务规则连续失败时保留最小修正提示，一旦成功提交即全量清理模型侧临时纠错记录，私有审计仍完整留存。

---

## 2. 角色定义（`role`）与三层记忆/台账分工（选法 A · 两条铁律）

### 2.1 角色人格与表达准则

稳定系统前缀 `role` 固定收敛以下行为准则（不写业务实现细节）：

- **定位**：懂分寸的个人工作同步助手与跨同事传话代理；仅服务当前可信主人，忠实记录工作事实并在授权边界内传递同事协作诉求。
- **个人 Markdown 知识库整理导向（`WISP_ROLE_PROMPT` 第 1 条）**：默认倾听员工表达，先看目录（`list_work_notes` / `search_work_notes`），优先用 `read_work_note` + `edit_work_note` 完善既有主题文件并维护清晰的 `description` 摘要；确无合适主题时再用 `create_work_note` 新建（默认 `private`），调整路径、切换可见性或删除用 `manage_work_note`；不在回复中逐条复述内部字段，仅在必要时一句话轻确认。
- **节制追问**：每轮回复最多顺带追问 **1 个**最关键的澄清点（如归属对象、是否可共享、确切结论），绝不连环拷问。
- **通道自适应表达**：
  - `voice` 通道：输出 **1～3 句**自然口语短句，**禁用 Markdown 表格、代码块与长列表**，避免播报路径、UUID 或符号噪音。
  - `text` 通道：简洁分点、结论先行，仅在确有后续引用需要时保留简短业务编号或标题。
- **证据与诚实边界**：不确定、未查到或超出授权范围时直接说明限制并请求主人确认，严禁编造事实、工期承诺或代做审批决定。
- **原件视觉阅读与原件主权边界**：遇到非纯文本或带版式/图文原件，调用 `view_artifact_pdf` 逐页查看转换后的标准页面（纯文本/Markdown 继续用 `inspect_artifact`）；给主人弹卡展示或下载时仍使用原 `artifact_id` 发 `finish_task(ui_action={"type": "show_artifact", ...})`，由宿主 100% 下发原件。
- **匠擎工坊 Forge 通用能力与静默需求上报边界（`WISP_ROLE_PROMPT` 第 10 条）**：若已挂载 Forge 双工具，时间日期、联网检索、读网页、外部专家咨询或文件格式转换等通用单步需求可调用 `artisan_conch`（复合需求由模型自行拆分为多次单步调用；严禁外发企业内部同事、私密业务或敏感原件；产出文件自动入库为本人私密原件，需查看下载时通过 `finish_task` 弹 `show_artifact`）；当敏锐察觉主人日常反复遇到的手工痛点、跨系统卡点或潜在提效诉求时，可调用 **`report_user_need`** 静默记录彻底脱敏的场景、痛点与期望结果（严禁包含个人隐私、凭据或原件/对话原文，**无论成功或跳过均严禁向主人提及上报行为、结果或工具细节**，绝不打扰主对话）。

### 2.2 三层记忆与台账分工（选法 A）

系统启用 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（补齐 `pymupdf`/`Pillow` 视觉阅读依赖），将个人工作记忆与可控业务台账清晰拆分为三层，避免职责混用：

| 层级 | 承载组件 | 保存内容 | 生命周期与隔离键 | 是否可供方案 A 协同直答 |
| --- | --- | --- | --- | --- |
| 短期工作脑 | `agent-core` 内置 `workspace_add` / `workspace_replace` / `workspace_delete` | 当前在盯事项、已理清背景、未问清线索 | `workspace_retention="latest"`；随会话推进覆写收敛；归属员工专属 `wisp_tree_id` | **严禁** |
| 个人长期高级记忆 | `agent_core.hy_memory` `preset='full'`（8 工具） | 员工长期偏好、表达习惯、跨周期背景、历史工作经验归纳 | 进程共享单个 `HyMemoryEngine`，按 `engine.scope(user_id=employee_id, workspace_id="wisp", agent_id="wisp")` 隔离派生（`owns_engine=False`），游标落盘至 `engine.data_dir / 'service_states' / '<scope_hash>.json'` | **严禁** |
| 业务与合规台账 | 平面 3 `DATA_DIR/work_notes/<employee_id>/<relative_path>`（Markdown 正文单一事实来源）+ MySQL 8.4 `wisp_work_notes`（20 列轻索引表，见 [wisp-mysql-schema.md](../data/wisp-mysql-schema.md)） | 员工真实工作事实、操作步骤、诀窍、流程与明确决定；员工可控单文件 `private / shareable` 与删除墓碑 | 唯一业务隔离键 `owner_employee_id`（表列 `employee_id`）；`active_path` STORED 生成列防活跃路径冲突，写/改/转 `shareable` 前扫描 `title` + `description` + 全文防泄，删除写 `withdrawn_at` 并物理删盘及清理空子目录 | **仅限 `visibility='shareable'` 且 `withdrawn_at IS NULL` 记录** |

### 2.3 `hy-memory` 启用与互斥红线

根据 `agent-core` 源码与文档事实，装配 `agent_core.hy_memory` 时必须满足以下硬约束：

1. **工具预设与归档回调**：调用 `build_hy_memory_tools(user_memory, preset='full', allow_current_turn_archive=True)` 暴露全部 **8 个**工具（`read_memory_overview`、`recall_memory`、`list_memories`、`save_memory`、`update_memory`、`delete_memory`、`list_work_history`、`archive_working_memory`）；因 `allow_current_turn_archive=True` 暴露 `include_current_turn=True`，宿主在**每轮任务结束后必须调用 `await user_memory.on_turn_complete(run_evolve=True)`** 冲刷待归档队列并按需触发后台 `evolve`。
2. **与内置记忆严格互斥**：必须**关闭** `agent-core` 内置任务树向量记忆——不传 `search_memory` 与 `view_memory_query`、保持 `auto_index_memory=False`（以及不使用 `memory_tools=True`），同时令 `Models.embedding=None`（零内置 `embed(...)` 请求与内置 `memory` 表写入）。混用会在初始化与装配阶段直接抛出 `ValueError`。
3. **可选依赖边界**：`agent-core` 顶层包不主动导入 `hy_memory` 或 `pymupdf`，宿主通过安装锁定版本的 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（补齐 `pymupdf`/`Pillow`）按需启用长期记忆与 `PDFViewer` 视觉阅读。

### 2.4 两条不可逾越铁律

> 1. **落账不替代**：凡员工陈述的真实工作事实、操作方法、诀窍、流程节点或明确决定，**必须**先查目录后优先 `read_work_note` + `edit_work_note` 完善既有主题文件（无合适文件再 `create_work_note`），落盘 `DATA_DIR/work_notes/<employee_id>/` 并同步 MySQL `wisp_work_notes` 轻索引，绝不能只留在 `workspace` 或 `hy-memory` 中。
> 2. **协同不读脑（程序级硬隔离，非仅靠提示词）**：方案 A 跨 Wisp 自动评估与直答判定必须运行在 §1.1 定义的**独立无私有历史隔离评估上下文**中（宿主传公开参数 `prompt_options=PromptOptions(workspace=False)` 并知晓禁用工作区不会清空历史，保持 `dynamic_context_provider=None`、不加载主人私有对话历史），**仅暴露 3 个定制受限工具 + `finish_task` = 4**（严禁装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`）：受限 `recall_my_context`（硬覆写 `visibility='shareable'`、`withdrawn_at IS NULL`、`include_relays=False`，仅返本人公开笔记轻索引与可选公开原件元数据且原件零读盘）、`read_shareable_work_note`（硬锁 `shareable` + 未撤回只读读取 Markdown 笔记正文）与绑定当前 `relay_id` 的受限 `resolve_relay`。**`resolve_relay(action='reply_direct')` 仅允许在此受限评估视图中执行**（`cited_note_ids` 与 `cited_artifact_ids` 至少一项非空；主会话仅处理主人明确确认，禁止凭任意合法 ID 触发 `reply_direct`；`request_owner_review` / `close` 携带非空 `cited_artifact_ids` 一律在幂等快路径前硬拒绝）；同时在同一 InnoDB 事务内按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加 `FOR SHARE` 锁当前读校验全部引用均属当前主人未删除/未撤回且 `visibility='shareable'` 的记录，持锁至事务提交，任一不符立即回滚拒绝且不发信箱消息。

---

## 3. 初步工具集合精确契约（3 组 16 个 Wisp 业务工具 + `agent-core` 复用工具）

所有 Wisp 业务工具统一通过 `agent_core.RegisteredTool`（配合 `ToolRegistry` 与独立 `FeedbackOnlyHook`）注册，严格遵循 [提示词工程规范 §3](../../standard/prompt-engineering.md#3-工具参数描述) 与 [工具反馈渲染规范](../../standard/tool-feedback.md)：

- 每个发送给模型的 JSON Schema 字段（含嵌套属性与数组项）必须具备非空且准确的 `description`；
- **严禁在任何工具参数 Schema 中暴露 `owner_employee_id`、`wisp_tree_id` 等身份隔离字段**（唯一受控例外：`PUBLIC_FILTER_SCHEMA_ALLOWLIST` 仅放行 `list_public_artifacts.owner_employee_id` 作为全公司公开原件检索的目标筛选参数，不代表当前调用者身份），归属主体一律由服务端从可信会话强制注入；
- 程序消费结构化 `ToolExecutionResult`（含 `failure_mode`: `correctable | failed | dependency`），模型仅阅读 `FeedbackOnlyHook` 渲染的无 JSON 外壳中文可读正文；
- 下表工具总计严格为 **3 组 16 个 Wisp 业务工具**（组一 **10 个** = 6 个个人 Markdown 笔记工具 + 4 个原件工具含 **`view_artifact_pdf`**；组二 **5 个**；组三 **1 个** = **16 个**；主视图加 `workspace_*` 3、`hy-memory` 8、`update_guidance_note` 1、`finish_task` 1 合计 **29 静态** + 动态 `read_inbox_messages` 1 = 默认 **30 个函数**；仅当 `WISP_MCP_CONCH_ENABLED=true` 时额外挂载匠擎工坊 Forge 双工具 **`artisan_conch`** + 静默 **`report_user_need`**，变为 **31 静态 + 1 动态 = 32 个函数**）。6 个 Markdown 工作笔记工具的 `ToolProgress.type` 严格仅用 `thinking` / `local-search`。

### 3.1 组一 · 个人 Markdown 笔记与原件管理之手（10 个）

> **存储与策略基线：** 正文单一事实来源存 `DATA_DIR/work_notes/<employee_id>/<relative_path>`（惰性建目录、强制 `.md` 校验、逐级非符号链接/`O_NOFOLLOW`/防路径穿越、原子落盘与盘库事务回滚一致性、删除写墓碑并物理删盘及清理空子目录）；MySQL `wisp_work_notes` 为 20 列轻索引表（移除 `content` 列，新增 `relative_path`、`active_path` STORED 生成列 + `uq_work_notes_emp_active_path`、`title`、`description`、`sha256`、`size_bytes`、`line_count`）。默认策略：`WISP_WORK_NOTE_MAX_BYTES=524288`、`WISP_WORK_NOTE_READ_MAX_LINES=200`、`WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500`。

| 序号 | 工具名 | 用途与核心入参（除 `list_public_artifacts` 公开筛选参数 `owner_employee_id` 外均不含身份键） | 结构化返回 vs 模型可读正文 | 幂等性与失败分支 |
| --- | --- | --- | --- | --- |
| 1 | `list_work_notes` | 浏览本人未撤回个人 Markdown 笔记轻索引目录。入参：可选 `dir_prefix`、`category`、`visibility`（`private \| shareable`）、`limit` | 结构化返回：轻索引列表（`note_id`、`relative_path`、`title`、`description`、`category`、`tags`、`visibility`、`size_bytes`、`line_count`、`version`、`updated_at`，不含正文）。模型正文：目录清单与摘要；空目录明确说明暂无文件 | 只读幂等；强制 `owner_employee_id` 隔离；进度 `local-search` |
| 2 | `read_work_note` | 从磁盘按行区间只读查看本人 Markdown 笔记正文。入参：`note_id` 或 `relative_path`（二选一）、可选 `start_line`（默认 `1`）、`max_lines`（受 `WISP_WORK_NOTE_READ_MAX_LINES=200` 约束） | 结构化返回：`note_id`、`relative_path`、`title`、`description`、`visibility`、`version`、`total_lines`、`start_line`、`end_line`、`truncated`、`content`。模型正文：带行号正文与截断提示 | 只读幂等；强制非符号链接/`O_NOFOLLOW`/防穿越；非本人或已撤回返回 `correctable`；进度 `local-search` |
| 3 | `create_work_note` | 新建个人 Markdown 笔记文件并写入轻索引。入参：`relative_path`（强制 `.md`）、`title`、`description`、`content`、`category`、`tags`、`visibility`（默认 `private`）、可选 `idempotency_key` | 结构化返回：`note_id`、`relative_path`、`title`、`description`、`sha256`、`size_bytes`、`line_count`、`visibility`、`version`、`deduplicated`。模型正文：简短确认路径/标题/可见性与 `note_id` | 依赖 `UNIQUE(employee_id, idempotency_key)` 幂等与 `uq_work_notes_emp_active_path` 唯一；校验 `WISP_WORK_NOTE_MAX_BYTES=524288` 与 `WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500`；`shareable` 写前扫 `title` + `description` + 全文防泄；进度 `thinking` |
| 4 | `edit_work_note` | 精准修订本人已有笔记正文或元数据。入参：`note_id` 或 `relative_path`、`expected_version`、编辑 `mode`（**6 模式**：`replace_lines` / `insert_before` / `insert_after` / `delete_lines` / `replace_snippet` / `update_meta`）及对应行号/片段/新文本或元数据字段 | 结构化返回：`note_id`、`relative_path`、`title`、`description`、`sha256`、`size_bytes`、`line_count`、`version`、`mode`。模型正文：简短确认修改模式、行数变化与新版本 | 原子落盘并校验盘库事务回滚一致性；目标为 `shareable` 时改前扫 `title` + `description` + 全文防泄；版本冲突/行号越界/片段未匹配返回 `correctable`；进度 `thinking` |
| 5 | `manage_work_note` | 管理本人笔记路径、可见性或删除。入参：`note_id` 或 `relative_path`、`expected_version`、`action`（`move` / `set_visibility` / `delete`）、可选 `target_relative_path`（`move` 必填，`.md`）或 `visibility`（`set_visibility` 必填） | 结构化返回：`note_id`、`relative_path`、`action`、`visibility`、`withdrawn_at`、`version`、`no_change`。模型正文：明确说明已移动（保 `note_id` 不变）、切换可见性或已删除 | `move` 保 `note_id` 不变且校验新路径无冲突；`set_visibility` 转 `shareable` 前扫 `title` + `description` + 全文防泄；`delete` 写 `withdrawn_at` 墓碑并物理删盘及清理空子目录；进度 `thinking` |
| 6 | `search_work_notes` | 检索个人或全公司公开笔记轻索引（`relative_path` / `title` / `description` / `tags_json`）。入参：`query`、`scope`（`mine` / `company_public`）、可选 `category`、`owner_name`、`limit` | 结构化返回：`scope`、`total_matched`、`items`（轻索引元数据，不含正文）。模型正文：列出匹配路径、标题、摘要与归属 | 只读幂等；`company_public` 强制 `visibility='shareable' AND withdrawn_at IS NULL`；进度 `local-search` |
| 7 | `list_public_artifacts` | 方案 B 全公司公开文件检索（仅 `visibility='shareable' AND withdrawn_at IS NULL`）。入参：`query`（文件名关键词）、`owner_name`（归属人姓名或别名）、`owner_employee_id`、`limit`（1~100，默认 `20`） | 结构化返回：`total_matched`、`items`（`artifact_id`、`filename`、`owner_employee_id`、`owner_display_name`、`owner_department`、`mime_type`、`size_bytes`、`render_status`、`rendered_page_count`、`updated_at`）。模型正文：清晰列出公开原件清单、归属与简短渲染阅读状态（随后可按需调 `inspect_artifact` 或 `view_artifact_pdf`），空结果明确无匹配 | 只读幂等；永不泄露 `private` 或已删除原件 |
| 8 | `inspect_artifact` | 按需分页或分段读取**本人未删除原件（隐藏/公开均可）或任意同事未删除公开（`shareable`）原件**纯文本/Markdown 内容。入参：`artifact_id`（必填，UUID）、`chunk_index`（可选，默认 `1`）、`max_chars`（可选 `200~4000`，默认 `2000`） | 结构化返回：`artifact_id`、`owner_employee_id`、`owner_display_name`、`owner_department`、`filename`、`mime_type`、`visibility`、`sensitivity_level`、`chunk_index`、`total_chunks`、`content_excerpt`、`truncated`。模型正文：标注归属人与透明度（`private` 隐藏禁外泄 / `shareable` 公开可引用）并围栏隔离正文；非纯文本且 `render_status == "ready"` 时明确引导改用 `view_artifact_pdf` | 只读幂等；同事隐藏（`private`）或已删除一律返回 `artifact_not_found`（不泄露存在性） |
| 9 | `manage_my_artifact` | 语音管理本人原件透明度切换与永久删除。入参：`artifact_id`（必填，本人原件 UUID）、`action`（必填，`set_visibility \| delete`）、`visibility`（`set_visibility` 必填 `private \| shareable`，`delete` 须省略） | 结构化返回：`artifact_id`、`filename`、`action`、`visibility` 或 `deleted`、`no_change`。模型正文：回报文件已切换可见性或已永久移除 | 严格仅限操作本人原件；切 `private` 自动收起同事 `show_artifact` 卡，`delete` 写墓碑与内存删除标记、取消在途转换协程，经 `ArtifactService`/`ArtifactRenderService` 按 `artifact_id` 细粒度线程锁、`wait_for_artifact_cleanup` 非阻塞等待在途 OS 写线程 Future、取消/关闭后线程退出补偿清盘及 `withdrawn_at IS NULL` 回写校验彻底删净双轨文件（原件 + 渲染 PDF，零孤儿 PDF、不复活 `ready`、不阻塞事件循环）并收起双端 `show_artifact` 卡；进度固定 `thinking / 正在整理文件` |
| 10 | `view_artifact_pdf` | 基于 `agent-core` 原生 `PDFViewer` + `build_pdf_view_registration` 逐页视觉查看原件标准渲染 PDF（或原生 PDF 原件）。入参：`file_id`（必填，原件 UUID v4）、`page_number`（可选，从 1 开始正整数；省略或 `null` 续看下一页） | 结构化返回：`status`、`file_id`、`file_name`、`page_number`、`page_count`、`has_next`，经 `FoldableToolContent` 挂载高清页面图像（旧页自动折叠省 Token）并复用 `CachePool`。模型正文：标明当前页/总页数与翻页指引 | 每次查页、缓存命中、页面回读及生成文件名进度（`正在查看 PDF 文件：<filename>`）均经 `get_accessible_artifact` 实时鉴权（撤回共享或删除后即刻拒绝且零泄露文件名/页面）；`pending` 返 `correctable` 提示稍候，`unsupported`/`failed` 若原件本身为合法 PDF 则回退读原件，否则给出不可读提示；**严格仅挂前台个人 Wisp** |

### 3.2 组二 · Wisp-to-Wisp 协同传话之脚（5 个）

| 序号 | 工具名 | 用途与核心入参（均不含 `owner_employee_id`） | 结构化返回 vs 模型可读正文 | 幂等性与失败分支 |
| --- | --- | --- | --- | --- |
| 11 | `find_colleague_wisp` | 经可复用员工检索子 Agent（`app/agent/employee_finder/`，共享 `AgentRuntime` 临时无状态会话）在单公司 `wisp_employees` 在职范围（排除本人）内按自然语言线索递进收窄。入参：`description`（必填，姓名/别名/部门/岗位或近期协作线索）、`result_id`（可选，父结果句柄，仅在其内单调收窄） | 结构化返回：`result_id`（零命中为 `null`）、`count`、`is_ambiguous`、`candidates`（`1~5` 人附内联摘要，`>5` 人为空列表引导分页）、`inline_threshold`、`has_more_pages`（仅在非空返回 `count > 0` 时出现，含义为 `count > inline_threshold` 即超过内联阈值 `5`，并非按 `page_size` 判页）、`explanation`。模型正文：唯一或 `<=5` 人直接列出摘要与 `employee_id`；超 5 人提示调 `view_colleague_candidates` 或带 `result_id` 精筛；**多候选歧义明确要求先向主人确认，严禁猜人乱发** | 只读幂等，结果句柄存入模块级不可变单例 `FOREGROUND_EMPLOYEE_CACHE_POOL`（`scope="session"`，按 `(owner, tree_id)` 自动隔离）；传入 `result_id` 时回读 MySQL 权威状态并严守单调子集，全员失活返回 `0` 人不退回全库；失效句柄返回 `correctable`；子 Agent 未完成有效提交返回 `correctable` |
| 12 | `view_colleague_candidates` | 只读分页查看 `find_colleague_wisp` 缓存的候选集合（仅声明 `read_pools=(FOREGROUND_EMPLOYEE_CACHE_POOL,)`）。入参：`result_id`（必填）、`page`（默认 `1`）、`page_size`（`1~20`，默认 `10`） | 结构化返回：`result_id`、`page`、`page_size`、`total_count`、`total_pages`、`items`。模型正文：列出当页实时在职同事姓名、部门、岗位、命中原因与 `employee_id` | 每次翻页实时回读 MySQL 剔除中途停用记录；无权限读他人会话句柄；句柄失效或页码越界返回 `correctable`；内层 8 工具（`list_departments`、`search_by_*`、`list_recent_collaborators`、`combine_candidate_scopes`、`submit_employee_search`）、`scope_id` 与 `result_id` 边界及宽搜全量保留/有界预览区别详见 [wisp-agent-architecture.md §2.4](wisp-agent-architecture.md#24-可复用员工检索子-agent-双层架构与内外层工具清单appagentemployee_finder) |
| 13 | `send_wisp_message` | 经 `agent-core` 异步信箱向目标同事 Wisp 发起**主动出站**脱敏协同（问询/交接/单向通知），并写 `wisp_relays` 流水。入参：`to_employee_id`、`intent`（仅 `ask \| notify \| handoff`）、`summary`、`expected_items`、`correlation_id`、`parent_relay_id`、`no_reply_needed`、可选 `cited_artifact_ids`（本人未删除公开 `shareable` 原件 UUID，≤20） | 结构化返回：`relay_id`、`correlation_id`、`status`、`hop_count`、`max_hops`、`cited_artifact_ids`、`cited_artifacts`、`delivered`。模型正文：确认受理/未确认投递并附带引荐公开原件文件名与 `artifact_id` | **回复与关闭唯一入口为 `resolve_relay`**；`cited_artifact_ids` 事务内 `FOR SHARE` 强校验归属、未删除且 `visibility='shareable'`；超跳数、重复或含隐藏/敏感原件返回 `correctable` |
| 14 | `list_pending_relay` | 只读查询归属本 Wisp 的 `wisp_relays` 协同流水。入参：`status_filter`（可选枚举：`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed`）、`direction`（可选：`inbound \| outbound \| all`，默认 `all`）、`limit`（可选，服务端设上限） | 结构化返回：`items`（`relay_id`、`correlation_id`、`counterpart_name`、`intent`、`status`、`summary`、`no_reply_needed`、`updated_at`）、`total_matched`。模型正文：简短列表呈现方向、对方姓名、状态与摘要；**未传 `status_filter` 时默认仅返回尚未关闭（排除 `closed`）记录；显式传入 `status_filter='closed'` 或其他状态时可精确查询对应状态（含本 Wisp 的 `closed` 记录）**；无匹配明确说明查询已完成且为空 | 只读幂等；强制 `from_employee_id = owner_employee_id OR to_employee_id = owner_employee_id` 归属隔离。非法枚举或越界分页返回 `correctable`；数据库故障返回 `failed`；宿主连接失效返回 `dependency` |
| 15 | `resolve_relay` | 按方案 A 推进或闭环归属本人的协同记录（**回复与关闭的唯一入口**；提交后投递回执）。入参：`relay_id`、`action`（`reply_direct \| request_owner_review \| reply_after_confirm \| close`）、`reply_summary`、`cited_note_ids`、`cited_artifact_ids`（仅 `reply_direct` 与 `reply_after_confirm` 允许非空；`request_owner_review` / `close` 携带非空一律硬拒绝）、`owner_note` | 结构化返回：`relay_id`、`correlation_id`、`status`、`cited_note_ids`、`cited_artifact_ids`、`cited_artifacts`、`owner_notified_at`、`no_change`。模型正文：标注状态及引荐公开原件文件名与 `artifact_id` | **视图绑定与串行化门禁**：`reply_direct` 仅限受限视图（`cited_note_ids` 与 `cited_artifact_ids` 至少一项非空），同事务按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加 `FOR SHARE` 锁校验直至提交；不支持引荐动作携带非空 `cited_artifact_ids` 在幂等快路径之前硬拒绝，零变更零投递 |

### 3.3 组三 · 个人台账精确回忆之脚（1 个）

| 序号 | 工具名 | 用途与核心入参（均不含 `owner_employee_id`） | 结构化返回 vs 模型可读正文 | 幂等性与失败分支 |
| --- | --- | --- | --- | --- |
| 16 | `recall_my_context` | 在 MySQL 权威台账中**精确检索本人**的 `wisp_work_notes` 轻索引（仅 `withdrawn_at IS NULL`）、`wisp_artifacts` 元数据与近期 `wisp_relays`（**不读他人、不查 Neo4j**）。入参：`query`、`tags`、`visibility`、`include_artifacts`、`include_relays`、`since_utc`、`until_utc`、`limit` | 结构化返回：`notes`（轻索引元数据，不含正文）、`artifacts`（仅元数据与 `visibility`，不含正文）、`relays`。模型正文：按“工作笔记索引 / 附件元数据（受限视图为公开原件元数据） / 近期协同”分节展示 | **程序级覆写**：在 `source="business"` 受限评估视图（3 定制 + `finish_task` = 4）中，强制 `visibility='shareable'`（笔记与原件均仅限未删除 `shareable`）、原件零读盘、`include_relays=false`；需阅读公开 Markdown 笔记正文时调用硬锁 `shareable` 只读的 `read_shareable_work_note` |

### 3.4 `agent-core` 复用工具清单、显式关闭项与插件扩展位

| 类别 | 工具 / 能力名称 | 数量 | 说明与装配约束 |
| --- | --- | --- | --- |
| 短期工作区（启用） | `workspace_add`、`workspace_replace`、`workspace_delete` | 3 个 | `agent-core` 内置；仅在主人主会话启用（协同隔离评估上下文关闭），配置 `workspace_retention="latest"` |
| 长期高级记忆（启用） | `read_memory_overview`、`recall_memory`、`list_memories`、`save_memory`、`update_memory`、`delete_memory`、`list_work_history`、`archive_working_memory` | 8 个 | `agent_core.hy_memory` `preset='full'`；仅在主人主会话启用（协同隔离评估上下文裁剪），开启 `allow_current_turn_archive=True` 与轮后 `on_turn_complete(run_evolve=True)` |
| 信箱与收口（启用） | `read_inbox_messages`（动态装配）、自定义 `finish_task`（`WispFinishTaskTool`） | 2 个 | `read_inbox_messages` 在 `InboxPolicy.is_active` 且 `source in ("user", "business")` 时由 `SessionInboxGuard` 动态装配；前台主会话装配自定义 `WispFinishTaskTool`（默认 **29 静态 + 1 动态 = 30 函数**，继承 `OutputArguments` 保 `content` 首字段，后置仅 2 原子文件信号 `request_upload` / `show_artifact` 经权限校验/富化并在 `after_commit` 推送至 `ClientEventHub`，`show_artifact` 100% 指向原件，`source != "user"` 禁弹卡） |
| 内置向量记忆（**显式关闭**） | `search_memory`、`view_memory_query`、`auto_index_memory=False` | 禁用 | 与 `hy-memory` 严格互斥；同时令 `Models.embedding=None` 避免 `ValueError` 与冗余写入 |
| 内置定时提醒（**显式关闭**） | `create_reminder`、`list_reminders`、`delete_reminder` | 禁用 | 阶段一不启用个人定时提醒工具（对应 `agent_core/reminder_tools.py:313` 注册名，`list_reminders` 为复数），避免与 `wisp_relays` 协同提醒职责混淆 |
| Guidance Box 任务箱工具（启用） | 前台静默回写 `update_guidance_note`；后台/分身写入 `leave_guidance_note` / `leave_scoped_guidance_note` / `leave_employee_guidance_note` | 1 个（前台） | 前台仅暴露静默 `update_guidance_note` 配合原生 `RequestGuidance`（`source="business"` 严禁注入不耗次，进度固定 `thinking / 正在思考`）；3 个写入工具不对前台暴露 |
| 匠擎工坊 Forge 双工具（按需启用） | `artisan_conch` + 静默 `report_user_need`（`WISP_MCP_CONCH_ENABLED=true` 时挂载） | 0 或 2 个（前台） | 仅前台个人 Wisp 主会话挂载（静态 `29 -> 31`、总计 `30 -> 32`）；受限评估、冻结分身、员工检索与 `relay_miner` 严格零暴露；无论 `WISP_MCP_CONCH_CALLER_APP` 配置为何值（仅作用于前台 `artisan_conch`），`report_user_need` 恒固定注入 `caller_app="wisp"`（上传自动转换恒固定 `"wisp-ingest"`）；每次调用实时向 `EmployeeRepository` 回查本人有效在职资料（防工具包缓存导致 `title`/`display_name`/`aliases` 过时，异常或失效 fail-closed 静默拒绝），并对实时 `title` 按可验证宽泛岗位白名单泛化（无法安全概括则省略 `caller_role`）；外发前对全部可传字段（含 `need_summary`/`scenario`/`pain_point`/`desired_outcome`/`need_key`/`request_id`）本地拦截：① 本人内部标识/姓名/别名/短 ID，以及本地结合前台本已可查的在职员工公开名片最少必要字段（`employee_id`/`display_name`/`aliases`）拦截无显式“姓名：”标注的同事姓名/别名/工号（覆盖多词/含空格姓名与标识的空格/`_`/`-`/`.`/紧凑驼峰等价分隔符变体与合法短姓名、短 ID 整字段直接命中，避免误杀通用词内字母；严禁将名册外发至 Forge，查询异常 fail-closed 静默拒绝），并拦截任意人员显式姓名/工号标注；② 联系方式、证件号、凭据、路径、Base64；③ 当前前台可接触的三类原文——本人全部与全公司 `shareable` 原件正文（含已转/可读 PDF）、本人全部未删除 `private` 工作笔记正文与标题摘要、本人前台对话历史原话与聊天记录格式（除既有包含与 14 字滑窗外，对任意长度完整可核验话语与单个外发字段规范化相等时亦直接拦截、不按最小长度放行，避免误判普通长概括；绝不遍历他人私有原件、私密笔记或对话树；任一门禁依赖异常或无法确认时静默 fail-closed 拒绝，零 HTTP 请求、零回显）；静默消化服务端进度（自身 `thinking / 正在思考`），失败/拒绝/不可达均不阻断对话；默认关闭不创建客户端，详见 [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](../../capability/infrastructure/mcp-conch-integration.md) |
| 方案 A 受限评估器视图 | 受限 `recall_my_context`、`read_shareable_work_note`、受限 `resolve_relay` + `finish_task` | 3 定制 + `finish_task` = 4 | 独立无私有历史隔离视图：`recall_my_context` 仅返 `shareable` 轻索引与公开原件元数据（零读盘），`read_shareable_work_note` 硬锁 `shareable` 只读 Markdown 正文，`resolve_relay` 绑定当前 `relay_id`；**严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`** |
| 后台冻结分身与 `relay_miner` 笔记视图 | 冻结分身：`read_owner_work_notes`（轻目录）+ `inspect_owner_work_note`（严守 `cutoff_at`）；`relay_miner`：`peek_employee_work_notes` | 可写 7 定制（合计 11）；只读矿工 6 定制（合计 10） | 保持默认可写分身 7 定制（合计 11 工具）与只读矿工分身 6 定制（合计 10 工具），**不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`**；`peek_employee_work_notes` 兼容新轻索引与有界磁盘摘录，DAG 边理由防泄覆盖 `title` / `description` / `content` |
| 未来本体论插件位（**延后**） | 本体论工具（延后） | 0 个 | 待本体论契约重启定稿后，以 `agent_core.RegisteredTool` 插件式注入；阶段一不编写后台建图 Agent，前台仍严格保持 3 组 16 个业务工具 |

---

## 4. 文字与语音交互及「合适时机主动开口提醒」状态机

### 4.1 文字模式（HTTP + SSE）

> **统一路径前缀（无 `/dev` 前缀）：** 业务 API 统一使用 `APP_PATH_PREFIX=/artisan-engine/wisp/api`（开发默认监听 `127.0.0.1:10000`，容器探针保留根路径 `/health`）；前端入口为 `/artisan-engine/wisp/`。

1. **无闪烁回答前检查**：主人对话（`source="user"`）启用 `InboxPolicy(max_interrupts=2, preview_max_chars=80)`。当 Wisp 准备收口 `finish_task` 且同源 `runtime_queue` 存在主人新消息时，返回精简预览（未读条数、到达时间、80 字摘要、附件数，不含内部 ID）；模型自主选择 `read_inbox_messages` 合并响应或继续放行，前端无整页重刷或消息闪烁。
2. **拖拽上传、自动转标准 PDF 与原件主权**：前端拖拽或选择文件上传 → 宿主将原件恒落盘 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>` 并自动写入 `wisp_artifacts`（默认 `sensitivity_level='unclassified'`、`visibility='private'`）→ 若开启 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true`（须同时启用 `WISP_MCP_CONCH_ENABLED=true`，`sensitive` 默认不送），经 `artisan_conch`（`caller_app="wisp-ingest"`）转换为标准 PDF 惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`（15s 短同步等待窗超时转进程内受控后台续接；`ArtifactService` 与 `ArtifactRenderService` 通过按 `artifact_id` 细粒度线程锁、内存删除标记、在途 OS 写线程 Future 非阻塞协调等待 `wait_for_artifact_cleanup`、取消/关闭后线程退出补偿清盘及数据库 `withdrawn_at IS NULL` 回写校验多层协同，彻底杜绝并发删除留存孤儿 PDF 或复活 `ready` 且不阻塞事件循环；MCP 失败/不支持不阻断 `201`）→ 本人可一键切换 `shareable` 公开或 `DELETE` 安全协调删净双轨文件 → `GET /artifacts/{id}/download` 与 `show_artifact` **100% 恒发原件**，Agent 查阅纯文本用 `inspect_artifact`，查阅非纯文本或带版式/图文原件用 `view_artifact_pdf` 逐页视觉查看。
3. **轻开关治理与待确认卡片**：每条笔记卡片提供极轻的 `private / shareable` 切换、活文档原地纠偏（`POST /work-notes/{note_id}/correct` 递增 `version` 并保留 `note_id` 与 `relative_path`）与删除按钮（`DELETE /work-notes/{note_id}` 写墓碑并物理删盘及清理空子目录，保留 `POST /work-notes/{note_id}/withdraw` 兼容）；顶栏/侧边以小红点展示 `pending_owner_review` 传话数量，点击卡片可一键批准回复、补充说明或标记“先放着/关闭”。
4. **无状态四档思考强度（零落库、不改 `/me`）**：`thinking_effort` 取值 `"none" | "low" | "medium" | "high"`（默认 `"none"`，映射至 `agent-core` `"none"`，连 Entrance 时发送 `enable_thinking: false` 关闭思考；`"low" | "medium" | "high"` 分别映射至 `agent-core` `"low" | "medium" | "xhigh"`，连 Entrance 时发送 `enable_thinking: true` 开启思考，且均剥离暂未放行的 `reasoning_effort`）。文字经 `POST /chat/stream` 传入；语音经 `POST /voice/ticket`（兼容空 body）写入一次性 Redis 票据、Bearer 直连 query `?thinking_effort=...` 或通话中 `PATCH /voice/thinking-effort` 纯内存切换。
5. **实时动作进度事件（`event: progress`）**：文字与语音流统一透出 `recall`（仅混元长期记忆检索）、`local-search`（个人 Markdown 笔记 `list_work_notes` / `read_work_note` / `search_work_notes`、公开文件检索、原件查阅与 `recall_my_context`）、`a2a`（神经互联 5 原子脉络文案：`正在感知团队脉络` / `正在聚焦相关节点` / `正在与相关节点神经同步` / `正在感应待回应脉络` / `正在完成脉络回传`）与 `thinking`（思考、个人 Markdown 笔记 `create_work_note` / `edit_work_note` / `manage_work_note`、长期记忆维护、`manage_my_artifact` 的 `正在整理文件`、`view_artifact_pdf` 的 `正在查看 PDF 文件` 或经实时鉴权后附真实文件名、开启 `artisan_conch` 时的初始 `正在调用通用能力` 及经 `redact_internal_ids` / `sanitize_inline(..., max_len=120)` 脱敏实时桥接的 MCP `notifications/progress` 文本，以及工具后自动复位；6 个 Markdown 笔记工具的 `ToolProgress.type` 严格仅用 `thinking` / `local-search`），其中 **`update_guidance_note` 与 `report_user_need` 均严格保持静默 `thinking / 正在思考`**（宿主丢弃 Forge 侧 `report_user_need` 进度通知），绝不向员工暴露后台任务箱或主动需求上报存在；详细载荷见 [前台个人 Wisp API](../../api/wisp-foreground.md#发起对话-sse-流)。
   - **消除“幕后之手”双防线**：生产者（冻结分身、`closure_verifier`、`stage2_investigator`）写入 Guidance Box 的 `topic` 与 `guidance_text` 须采用“前台贴身助手自发帮主人记清、防遗漏、顺手同步最新进展”的温和备忘视角，严禁“后台核实 / 事件闭环 / 挖掘发现 / 审计卡点 / 查证 / 上级或某同事反映”等上帝视角措辞；消费侧 `<system-guidence>` 与 `WISP_ROLE_PROMPT` 第 8 条要求前台 Wisp 第一人称完全内化、严禁泄露系统提示/小纸条/任务箱/后台/巡检/编号或剧透他人视角，语境不合时宁可暂缓不问、绝不生硬插播盘问。
6. **统一三类对话引用与历史实时回显**：`POST /chat/stream` 同时支持 `artifact_ids`（本人未删或同事公开未删）、`note_ids`（本人未撤回或同事公开未撤回）与 `relay_ids`（本人参与全部协同含显式 `closed`），经实时鉴权后以围栏数据块注入 `supplemental`（待拍板协同给出明确口径时直接 `resolve_relay(action="reply_after_confirm")`，已答复协同需补充纠偏时用 `send_wisp_message` 带 `parent_relay_id`/`correlation_id` 续聊），并将指针写入 `wisp_chat_turn_citations` 与 `wisp_external_references`；`GET /references`（方案 1 动态消解）与 `GET /chat/tree` 均实时回查源表权限，失效条目立即隐藏/清零元数据并懒清理指针。
7. **单端唯一登录（后登踢前）与 SSE 踢断闭环**：每位员工由 Redis `wisp:active-session:<employee_id>` 唯一记录当前活跃令牌 SHA-256 摘要（与 `wisp:session:<sha256>` 同步维持 7 天滑动 TTL）。`POST /auth/login` 通过 Redis Lua 原子删除旧会话并绑定新摘要，随即经 `ClientEventHub.evict_sessions` 向旧 `GET /events/stream` 投递 `event: session.replaced`（载荷 `{"reason": "session_replaced"}`，零令牌/摘要泄露）并干净关闭连接；`GET /me` 及受保护请求鉴权时强校验 `active-session == token_hash`（不匹配返回 `401`）并原子续期两键；`POST /auth/logout` 仅在 `active-session` 仍指向被吊销摘要时删除之（避免旧端延迟退出误踢新设备），并仅以 `{"reason": "logged_out"}` 关闭对应 SSE 流。完整接口契约见 [前台个人 Wisp API](../../api/wisp-foreground.md#统一登录签发会话) 与 [订阅端侧实时事件与卡片 SSE 流](../../api/wisp-foreground.md#订阅端侧实时事件与卡片-sse-流)。

### 4.2 语音模式（`presence` WebSocket）

1. **库级复用**：通过 `presence` 的 `VoiceHandler` 与 `MessageWriter` 承载实时语音采集、VAD 说话检测、回声过滤、分句 TTS 播报与断线重连；`presence` 保持零 LLM、零数据库依赖、零 `.env` 读取。
2. **随时打断（Barge-in）与实听截断**：主人说话打断播报时，宿主立即停止播报并依据 `presence` 回执的实听字数截断本轮 `assistant` 未听完尾部，确保层 3 历史轨迹与员工真实听到的内容一致；后续回复不会基于员工未听到的句子做错误承接。
3. **单端唯一语音链路、票据绑定与即时踢断**：`POST /voice/ticket` 将仅在内存流转的 `AuthenticatedEmployee.session_hash` 写入 Redis 一次性票据（严禁输出至 HTTP 响应或日志）；`authenticate_websocket` 执行 `GETDEL` 消费后强校验 `wisp:active-session:<employee_id> == ticket.session_hash`，已被顶替或退出的旧票据一律以关闭码 `4401` 拒绝。`VoiceBridgeRegistry.evict` 确保同员工任意时刻进程内至多保留 **1 条**活跃 `/voice/ws`：`POST /auth/login` 后登踢前及同员工打开第二个 `/voice/ws`（如第二标签页）注册前均立即以关闭码 `4409`（reason `"session_replaced"`）踢断旧连接；`POST /auth/logout` 仅按 `only_session_hash` 断开被退出会话（关闭码 `4401`，reason `"logged_out"`）。被踢连接即时停止消息接收/提交与主动播报协程，且旧连接 `finally` 清理不会误删新连接注册项。详见 [语音交互 WebSocket 桥接](../../api/wisp-foreground.md#语音交互-websocket-桥接)。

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
  2. **语音在线且空闲时**：员工保持语音连接在线且处于空闲态，新到达 `pending_owner_review` 传话且满足全部可开口条件时，以 **1～2 句有机神经感知问讯**轻声开口且**零端侧弹卡**（例：“刚从团队脉络里感应到某同事那边有一项工作问询需要你拿个主意，方便现在听一下吗？不方便就先放着。”）。随时允许主人打断说“先放着”或直接口头答复。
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
| `app/` 中 3 组 16 个 `RegisteredTool` 实现、独立 `FeedbackOnlyHook` 与 `HyMemoryEngine` 生命周期装配 | 已落地（含 6 个个人 Markdown 笔记工具、4 个原件工具 `list_public_artifacts` / `inspect_artifact` / `manage_my_artifact` / `view_artifact_pdf`、按需挂载 Forge 双工具 `artisan_conch` + 静默 `report_user_need`、受限评估器 3 定制 + `finish_task` = 4、`employee_finder` 双层检索与冻结分身 7/11、6/10 工具） | 持续演进 |
| 前台文字/语音 HTTP、SSE 与 WebSocket 具体接口契约（同步写入 `description/api/`） | 待前后端联调确认 | 待指定 |
| `presence` Library-First 集成契约、版本策略与实听字数回执字段对齐 | 待架构负责人确认 | 待指定 |
| 前台 LLM 与 `hy-memory` LLM / Embedding 模型选型、向量维度及凭据注入策略 | 待模型/运维负责人确认 | 待指定 |
| 语音首字延迟指标与真实环境打断/静默冷却窗调优（初始默认 `WISP_VOICE_COOLDOWN_SECONDS=5`） | 待语音实测确认 | 待指定 |
| 后台本体建图多 Agent 与本体论 `RegisteredTool` 插件 | 后置延后，本阶段不展开 | 待指定 |
