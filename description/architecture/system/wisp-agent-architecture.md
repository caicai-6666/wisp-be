# 前台个人 Wisp 系统架构与协同契约

> **文档状态说明：** 本契约定义 `灵犀（Wisp）后端服务`（`wisp-be`）阶段一「前台个人 Wisp」的系统定位、工具契约、跨同事协同协议与前后台解耦边界。上下文 5 层装配、三层记忆细节与语音主动提醒见 [前台个人 Wisp 上下文、交互与工具精确契约](wisp-context-and-interaction.md)，MySQL 8.4 数据契约见 [前台个人 Wisp MySQL 8.4 数据契约](../data/wisp-mysql-schema.md)。文中严格区分：
>
> - **已确认架构决策**：**单公司独立部署**（无 `wisp_tenants` 与阶段一冗余 `tenant_id`，唯一业务隔离键为服务端可信注入的 `owner_employee_id`）；统一端口与访问路径（开发端口 `10000` / 业务 API 前缀 `APP_PATH_PREFIX=/artisan-engine/wisp/api`，无 `/dev` 前缀，容器探针保留根 `/health`）；每位员工唯一常驻个人 Wisp；三层记忆与台账采用**选法 A**（`workspace_*` + `agent_core.hy_memory` `preset='full'`，开启 `allow_current_turn_archive=True` 与轮后 `on_turn_complete(run_evolve=True)` + 个人 Markdown 工作笔记文件系统 `DATA_DIR/work_notes/<employee_id>/<relative_path>` 与 MySQL 20 列轻索引表 `wisp_work_notes`）并严守「落账不替代 + 协同不读脑」两条铁律；平面 2 选用 **`MySQL 8.4 LTS`** 与 `agent-core[mysql,hy-memory,pdf]` 5 张框架表同库分前缀共存（现为 **11 张业务表，合计 16 张表**；迁移 `009-work-notes-filesystem.sql` 移除 `content` 大字段，迁移 `010-artifact-rendered-pdf.sql` 为 `wisp_artifacts` 新增 10 个标准 PDF 渲染件元数据列，`009`/`010` 均暂未在实机业务库 `wisp` 自动执行）；原件采用双轨存储与透明度控制（原始文件恒存 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>`，默认 `private` 隐藏，本人一键或语音切换 `shareable` 公开，`GET /artifacts/{id}/download` 与 `finish_task(ui_action="show_artifact")` **100% 恒发原件**；启用自动转换时经 `artisan_conch`（`caller_app="wisp-ingest"`）转换标准可读 PDF 惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`；`DELETE` 与渲染服务经按 `artifact_id` 细粒度线程锁、`wait_for_artifact_cleanup` 非阻塞等待在途写线程及 `withdrawn_at IS NULL` 回写校验多层协调删净双轨文件防孤儿 PDF）；Wisp-to-Wisp 协同采用**方案 A（保守透明）**且直答强校验 `cited_note_ids` 与 `cited_artifact_ids` 至少一项非空（对外心智升级为「神经互联」有机脉络，底层隐私隔离一字不松）；前台收敛为 **3 组 16 个 Wisp 业务工具**（组一 **10 个** = 6 个 Markdown 笔记工具 + 4 个原件工具含 `view_artifact_pdf`，组二 5 个，组三 1 个；主视图默认 **29 静态 + 1 动态（`read_inbox_messages`）= 30 函数**，开启 Forge 双工具 `WISP_MCP_CONCH_ENABLED=true` 时额外挂载 **`artisan_conch`** + 静默 **`report_user_need`** → **31 静态 + 1 动态 = 32 函数**；同事定位接入 `app/agent/employee_finder/` 双层候选集收窄）；方案 A 受限评估器保持 **3 定制 + `finish_task` = 4**（受限 `recall_my_context` 轻索引、`read_shareable_work_note` 硬锁 `shareable` 只读、受限 `resolve_relay`，严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`）；后台冻结分身保持 **7 定制 / 11 总计**（矿工只读 **6 / 10**，增设 `inspect_owner_work_note` 严守 `cutoff_at`，不装配上述 3 工具）；**前台个人 Wisp 零 Neo4j 耦合**；默认 `WISP_MAX_HOPS=3`、`WISP_WORK_NOTE_MAX_BYTES=524288`、`WISP_WORK_NOTE_READ_MAX_LINES=200`、`WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500` 与语音主动提醒冷却窗 `WISP_VOICE_COOLDOWN_SECONDS=5`（`voice_reminded_at` 单次去重、纯语音零弹卡）；强制以标准 Python 包依赖接入锁定版本的 **`agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`**（补齐 `pymupdf`/`Pillow` 视觉阅读依赖，不漂移上游 HEAD）作为唯一底层运行时（`agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`，严禁自研工具循环、会话状态机或信箱调度器）。
> - **已落地与待确认范围**：前台个人 Wisp 与 Guidance Box（`wisp_guidance_notes`，由后台/冻结分身/矿工写入，前台经 `agent-core` 原生 `RequestGuidance` 按 Top-K 限流以 `<system-guidence>` 临时注入——不再经 `dynamic_context_provider` 注入——并由静默工具 `update_guidance_note` 回写 `in_progress / done / failed` 配合巡检收口 `expired`）均已落地；本文仍不涉及后台本体构建多 Agent（史官/园丁/ROI 诊断）的内部逻辑、提示词或本体论写入工具。部分前后端联调细节、`presence` 版本策略、线上模型/维度选型及后置本体消费调度仍待后续任务确认。

---

## 1. 定位、阶段边界与前后台解耦总览

在阶段一演进中，系统采用**单公司独立部署**形态并优先交付低摩擦、可信赖的前台交互闭环：**每位员工拥有唯一常驻个人 Wisp Agent**（如 `Wisp_A`、`Wisp_B`），其唯一职责定位是：

1. **轻量访谈 / 同步助手**：通过文字或语音自然承接员工的日常同步、经验要点、前端文件投喂与纠偏撤回，依赖 `agent-core` `records` 自动留痕原始交互并以最低摩擦完成个人工作笔记记录；
2. **跨同事传话代理**：在员工之间通过异步信箱传递问询、交接、通知与确认请求，严守方案 A 保守透明边界与「协同不读脑」铁律，不越权拍板或代作承诺。

```mermaid
flowchart LR
    EmpA["员工 A（文字 / 语音 · 复用 presence）"] <--> WispA["个人专属 Wisp A（agent-core + hy-memory）"]
    EmpB["员工 B（文字 / 语音 · 复用 presence）"] <--> WispB["个人专属 Wisp B（agent-core + hy-memory）"]
    WispA <-->|"双向异步协同（agent-core Inbox）"| WispB
    WispA -->|"自动留痕与工具读写"| Plane2["平面 2：MySQL 8.4（agent-core 5 表 + wisp 11 表）"]
    WispB -->|"自动留痕与工具读写"| Plane2
    WispA -->|"前端上传（默认 private）"| Plane3["平面 3：原件存储与透明度控制"]
    WispB -->|"前端上传（默认 private）"| Plane3
    Plane2 -.->|"后置阶段消费（本阶段不实现）"| BackAgents["幕后本体多 Agent（本阶段不设计）"]
    Plane3 -.->|"只读分析与脱敏防泄后置消费"| BackAgents
    BackAgents -.->|"后置阶段写入（前台零耦合）"| Plane1["平面 1：Neo4j 本体图谱（延后）"]
```

### 1.1 Library-First 复用边界与零图耦合铁律

| 组件 / 依赖 | 阶段一职责边界 | 硬性约束 |
| --- | --- | --- |
| **`presence`** | 负责语音采集、VAD 停顿与打断检测、实听字数回执、回声过滤、分句播报与断线重连 | 零 LLM 调用、零数据库依赖、零 `.env` 读取 |
| **`agent-core`** | **唯一底层运行时**：以标准 Python 包依赖接入锁定版本的 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（导入模块 `agent_core`，补齐 `pymupdf`/`Pillow` 视觉阅读依赖以支撑原生 `PDFViewer`），承担常驻会话/实例管理、工具注册、异步信箱、`workspace_*` 短期工作脑、`MySQLStorage` 轨迹留痕、`PDFViewer`（`FoldableToolContent` + `CachePool`）与 `hy-memory` `preset='full'` 长期记忆 | 强制复用 `agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`；锁定提交不漂移上游 HEAD，严禁复制粘贴源码，严禁自研工具循环、会话状态机或信箱调度器；**关闭内置 `search_memory`、`view_memory_query` 与 `auto_index_memory=False`，且 `Models.embedding=None`** |
| **平面 2 / 平面 3** | MySQL 8.4 共库（`agent-core` 5 张框架表 + 11 张 `wisp_*` 业务表，合计 16 表）承接轨迹留痕、花名册、工作笔记轻索引（20 列，无 `content` 列）、原件元数据与 10 个渲染件元数据列（迁移 `010`）、协同流水、Guidance Box 任务箱、PIN 摘要、事件链 DAG、对话引用与外部引用表；平面 3 承接员工个人 Markdown 工作笔记正文（`DATA_DIR/work_notes/<employee_id>/<relative_path>`，惰性建目录、`.md` 强制校验、逐级非符号链接/`O_NOFOLLOW`/防路径穿越、原子落盘与盘库回滚一致、删除写墓碑并物理删盘及清理空子目录）与员工双轨原件存储（原始原件恒存 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>`，默认 `private` 隐藏，本人切 `shareable` 公开，`GET /artifacts/{id}/download` 与 `show_artifact` 100% 恒发原件；转换标准渲染 PDF 惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`；`DELETE` 与渲染服务多层协调删净双轨文件防孤儿 PDF） | **单公司部署，唯一业务隔离键为服务端可信注入的 `owner_employee_id`**（无 `wisp_tenants` 与阶段一冗余 `tenant_id`） |
| **平面 1（Neo4j）** | **不参与前台个人 Wisp 链路**（本体论建设当前延后；未来仅由后置阶段消费平面 2/3 台账后写入，见 [ontology-storage.md](../data/ontology-storage.md)） | **前台个人 Wisp 零 Neo4j 依赖，严禁在前台工具或同步链路直接读写图库** |

> **`agent-core` 唯一底层运行时硬约束（已确认）：**
>
> 1. **标准包依赖接入与版本锁定**：以标准 Python 包依赖方式引入锁定提交的 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（`pyproject.toml` 包名 `agent-core`，导入模块 `agent_core`，补齐 `pymupdf`/`Pillow` 视觉阅读依赖，不漂移上游 HEAD），**严禁复制粘贴 `agent-core` 源码进 `wisp-be`**。
> 2. **唯一运行时组件绑定**：强制指定 **`agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`** 为前台个人 Wisp 的唯一底层运行时——每位员工专属 Wisp 对应 `AgentRuntime` 管理的常驻会话/实例；跨 Wisp 异步协同投递与回答前信箱检查直接复用 `InboxPolicy`。`LLM_CONTEXT_WINDOW_TOKENS`（默认 `1000000` 即 1M，配置层强校验 `> 8192`）与 `LLM_MAX_COMPLETION_TOKENS`（默认 `16000`；`entrance` 强校验 `1~16000`）在 `WispAgentManager.start()` 中通过 `RuntimeSettings(context_window_tokens=..., generation=GenerationSettings(max_completion_tokens=...))` 传入唯一共享 `AgentRuntime`，统一生效于前台个人 Wisp、受限协同评估、冻结分身、`employee_finder` 与后台 `relay_miner`。Entrance/通行证模式下主对话与记忆抽取**严格白名单仅放行单模型 `deepseek-flash`**（拒绝 `deepseek-v4-pro` 及其他任意模型，锁定 `entrance` 协议防绕过，保留未配置待命与非 Entrance 直连兼容），支持 `ENTRANCE_PASS_FILE` 零明文 `0600` 加载、`hy-memory` 宿主日志脱敏 Filter 及无状态四档 `thinking_effort`（`"none" | "low" | "medium" | "high"`，默认 `"none"` 关闭思考，其余三档开启思考，零落库）。
> 3. **宿主职责边界与硬禁区**：**严禁自研工具循环（Tool Loop）、会话状态机（Session State Machine）或信箱调度器（Inbox Scheduler）**；`wisp-be` 仅负责宿主层可信身份注入（`owner_employee_id`）、平面 2 十一表台账读写、方案 A 协同策略与 `cited_note_ids` / `cited_artifact_ids` 校验、轮后 `await user_memory.on_turn_complete(run_evolve=True)` 回调及 `presence` 语音桥接。

---

## 2. 前台个人 Wisp 的 3 组 16 个精简「手和脚」（工具契约）

为避免工具泛滥引发模型选型混乱与延迟膨胀，前台个人 Wisp 业务工具收敛为 **3 组 16 个原子工具**（组一 **10 个** = 6 个个人 Markdown 工作笔记工具 + 4 个原件工具含 **`view_artifact_pdf`**；组二 **5 个**；组三 **1 个** = **16 个**）；另行复用 `agent-core` 内置 `workspace_*`（3 个）、`hy-memory` `preset='full'`（8 个）、静默 `update_guidance_note`（1 个）、自定义 `WispFinishTaskTool`（`finish_task`，继承 `OutputArguments` 保持 `content` 首字段并后置仅 2 类原子文件信号 `request_upload` / `show_artifact` 经 `after_commit` 下发，`show_artifact` 100% 恒发原件）与动态 `read_inbox_messages`（1 个），主视图默认 **29 静态 + 1 动态 `read_inbox_messages` = 30 函数**；当 `WISP_MCP_CONCH_ENABLED=true` 时仅在前台个人 Wisp 主会话额外挂载匠擎工坊 Forge 双工具 **`artisan_conch`** + 静默 **`report_user_need`**，变为 **31 静态 + 1 动态 = 32 函数**（方案 A 受限协同评估 `evaluate_inbound_relay_restricted` 保持 **3 定制 + `finish_task` = 4**、冻结分身 `FrozenAvatarSession` 保持 **7/11** 与矿工只读 **6/10**、员工检索 `EmployeeFinderRunner` 与后台 `relay_miner` 严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`，详见 [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](../../capability/infrastructure/mcp-conch-integration.md) 与 [前台个人 Wisp 上下文、交互与工具精确契约 §3](wisp-context-and-interaction.md#3-初步工具集合精确契约3-组-16-个-wisp-业务工具--agent-core-复用工具)）。6 个 Markdown 工作笔记工具的 `ToolProgress.type` 严格仅用 `thinking` / `local-search`；`WISP_ROLE_PROMPT` 第 1 条为个人 Markdown 知识库整理导向，同步引导遇到非纯文本或带版式/图文原件调 `view_artifact_pdf` 逐页查看转换后的标准页面（给主人弹卡展示/下载仍用原 `artifact_id` 发 `show_artifact`），第 10 条约束 `artisan_conch` 通用单步调用与复合拆分，同时约束 `report_user_need` 静默上报重复流程痛点、绝不向主人提及或打扰对话。

> **宿主自动留痕、三层记忆两条铁律与统一治理要求：**
>
> - **自动留痕与附件自动登记**：每一轮原始文字或语音转写由 `agent-core` `MySQLStorage`（`records` 表）自动落盘留痕；前端上传文件由宿主自动落盘平面 3（原件恒存 `DATA_DIR/artifacts/`；启用自动转换时经 `artisan_conch`（`caller_app="wisp-ingest"`）惰性落盘标准 PDF 至 `DATA_DIR/artifacts_rendered/`）、登记 `wisp_artifacts`（默认 `visibility='private'` 隐藏）并随本轮消息挂轻量引用（媒体件可同步绑定 `AttachmentReference`，扩展元信息与渲染阅读状态标签经 `supplemental` 数据块轻量注入），不再由模型调用上传工具。
> - **两条不可逾越铁律（选法 A）**：(1) **落账不替代**——员工真实工作事实、操作、诀窍、流程与决定必须落盘个人 Markdown 笔记（`DATA_DIR/work_notes/<employee_id>/<relative_path>`）并同步 MySQL `wisp_work_notes` 轻索引，不能只留在 `workspace` 或 `hy-memory`；(2) **协同不读脑（程序级硬隔离）**——`source="business"` 协同自动评估在独立无私有历史的隔离评估上下文中运行（宿主传公开参数 `prompt_options=PromptOptions(workspace=False)` 并知晓禁用工作区不清历史、保持 `dynamic_context_provider=None`、裁剪 `workspace_*`/`hy-memory`/全部写改管笔记与原件工具以及 `view_artifact_pdf`/`artisan_conch`/`report_user_need`），**仅暴露 3 个定制受限工具 + `finish_task` = 4**：受限 `recall_my_context`（硬覆写 `visibility='shareable'`、`withdrawn_at IS NULL`、`include_relays=False`，仅返本人公开笔记轻索引与可选本人公开原件元数据且原件零读盘）、`read_shareable_work_note`（硬锁 `shareable` 且未撤回只读读取 Markdown 笔记正文）、受限 `resolve_relay`（服务端绑定当前 `relay_id` 且 `reply_direct` **仅允许在此受限视图中执行**；主会话仅处理主人明确确认），同事务按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加锁当前读校验（`cited_note_ids` 与 `cited_artifact_ids` 至少一项非空），持锁至提交成功后才外发。
> - **统一运行时注册契约**：**3 组 16 个前台业务工具统一通过 `agent_core.RegisteredTool`（配合 `ToolRegistry` 与 `FeedbackOnlyHook`）注册**，实现结构化结果与模型可读正文分离。
> - **可信身份注入与唯一只读过滤例外**：除只读公开检索工具 `list_public_artifacts` 经 `PUBLIC_FILTER_SCHEMA_ALLOWLIST` 放行筛选参数 `owner_employee_id`（绝不用于鉴权）外，所有工具归属主体 `owner_employee_id` 均由服务端从可信会话强制注入，**严禁在任何其他工具参数 Schema 中暴露或信任模型自传身份字段**。
> - **静默 `report_user_need` 身份边界与三源原文外发门禁**：无论 `WISP_MCP_CONCH_CALLER_APP` 配置为何值（该配置仅作用于前台 `artisan_conch`），`report_user_need` 恒固定发送 `caller_app="wisp"`（上传自动转换恒固定 `"wisp-ingest"`）；每次调用实时向 `EmployeeRepository` 回查本人有效在职资料（避免工具包缓存导致 `title`/`display_name`/`aliases` 过时，查询异常或已失效 fail-closed 静默拒绝），对实时 `title` 按可验证的宽泛岗位白名单泛化（无法安全概括时省略 `caller_role`）；外发前对全部可传字段（含 `need_summary`/`scenario`/`pain_point`/`desired_outcome`/`need_key`/`request_id`）本地拦截：① 本人内部标识/姓名/别名/短 ID，以及本地结合前台本已可查的在职员工公开名片最少必要字段（`employee_id`/`display_name`/`aliases`）拦截无显式“姓名：”标注的同事姓名/别名/工号（均覆盖多词/含空格姓名与标识的空格/`_`/`-`/`.`/紧凑驼峰等价分隔符变体与合法短姓名、短 ID 的整字段直接命中，避免误杀通用词内字母；严禁将名册外发至 Forge，查询异常 fail-closed 静默拒绝），并拦截任意人员的显式姓名/工号标注；② 联系方式、证件号、凭据、路径、Base64；③ 当前前台可接触的三类原文——本人全部原件与全公司 `shareable` 原件正文（含已转/可读 PDF）、本人全部未删除 `private` 工作笔记正文与标题摘要、以及本人前台对话历史原话与聊天记录格式（除既有包含与 14 字滑窗外，对任意长度完整可核验话语与单个外发字段规范化相等时亦直接拦截、不按最小长度放行，避免误判普通长概括；绝不遍历他人私有原件、私密笔记或对话树；任一门禁依赖异常或无法确认时静默 fail-closed 拒绝，零 HTTP 请求、零回显、不阻断对话）。
> - **规范对齐**：遵循 [提示词工程规范](../../standard/prompt-engineering.md#3-工具参数描述)、[工具反馈渲染规范](../../standard/tool-feedback.md) 与 [多轮 Agent 上下文与记忆管理规范](../../standard/agent-context-management.md)。

### 2.1 组一 · 个人 Markdown 笔记与原件管理之手（10 个，读写平面 3 笔记/原件 + 平面 2 轻索引）

> **笔记文件系统安全与策略红线：** 正文单一事实来源为 `DATA_DIR/work_notes/<employee_id>/<relative_path>`（惰性建目录、强制 `.md` 扩展名、逐级非符号链接与 `O_NOFOLLOW` 防路径穿越、原子写盘并在 MySQL 事务回滚时补偿还原/删新文件、删除写墓碑 `withdrawn_at` 并物理删盘及清理空子目录）。策略默认上限：`WISP_WORK_NOTE_MAX_BYTES=524288`（单文件字节）、`WISP_WORK_NOTE_READ_MAX_LINES=200`（单次读盘行数）、`WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500`（每员工活跃文件数）。单文件 `private / shareable` 可见性在新建、编辑或切换为 `shareable` 前统一扫描 `title` + `description` + 全文执行防泄拦截；6 个笔记工具 `ToolProgress.type` 严格仅用 `local-search`（查/读/搜）与 `thinking`（写/改/管）。

| 序号 | 工具名 | 核心输入（概念字段） | 存储落点与默认行为 | 权限与失败边界 |
| --- | --- | --- | --- | --- |
| 1 | `list_work_notes` | 可选 `dir_prefix`、`category`、`visibility`、`limit` | 只读查询本人未撤回 `wisp_work_notes` 轻索引目录（含 `note_id`、`relative_path`、`title`、`description`、`size_bytes`、`line_count`、`version`，不含正文） | 仅查当前主人；进度 `local-search` |
| 2 | `read_work_note` | `note_id` 或 `relative_path`、可选 `start_line` / `max_lines`（受 `WISP_WORK_NOTE_READ_MAX_LINES=200` 约束） | 只读从 `DATA_DIR/work_notes/<employee_id>/` 按行区间读取本人 Markdown 笔记正文（含行号与总行数），零跨人读取 | 非本人、已撤回或路径越界/符号链接一律拦截；进度 `local-search` |
| 3 | `create_work_note` | `relative_path`（强制 `.md`）、`title`、`description`、`content`、`category`、`tags`、`visibility`（默认 `private`）、可选幂等键 | 原子写盘并事务写入 `wisp_work_notes` 轻索引（校验 `active_path` 唯一约束、单文件字节与每员工活跃文件上限） | 写 `shareable` 前扫描 `title` + `description` + 全文防泄；幂等防重；进度 `thinking` |
| 4 | `edit_work_note` | 目标 `note_id` 或 `relative_path`、`expected_version`、编辑 `mode`（**6 模式**：`replace_lines` / `insert_before` / `insert_after` / `delete_lines` / `replace_snippet` / `update_meta`）及对应参数 | 按模式精准修订磁盘正文或仅改元数据（`title`/`description`/`category`/`tags`），同步重算 `sha256`/`size_bytes`/`line_count` 并递增 `version`；事务回滚保持盘库一致 | 若目标为 `shareable`，改前扫描 `title` + `description` + 全文防泄；版本冲突返 `correctable`；进度 `thinking` |
| 5 | `manage_work_note` | 目标 `note_id` 或 `relative_path`、`expected_version`、动作（`move` / `set_visibility` / `delete`）、对应目标路径或可见性 | `move` 原子迁移路径并更新 `relative_path`/`active_path`（**保持 `note_id` 不变**）；`set_visibility` 原地切换 `private / shareable`；`delete` 写 `withdrawn_at` 墓碑、释放 `active_path` 并物理删盘及清理空子目录 | 转 `shareable` 前扫描 `title` + `description` + 全文防泄；严禁跨员工操作或路径穿越；进度 `thinking` |
| 6 | `search_work_notes` | `query`、`scope`（`mine` / `company_public`）、可选 `category`、`owner_name`、`limit` | 检索 MySQL 轻索引（`relative_path` / `title` / `description` / `tags_json`）；`mine` 查本人未撤回，`company_public` 仅查 `visibility='shareable' AND withdrawn_at IS NULL` | 永不泄露他人 `private` 或已撤回笔记；进度 `local-search` |
| 7 | `list_public_artifacts` | `query`、`owner_name`、`owner_employee_id`、`limit=20` | 方案 B 全公司公开文件检索（关联 `wisp_employees` 支持姓名与别名匹配） | 强制仅查 `visibility='shareable' AND withdrawn_at IS NULL`；永不泄露隐藏或已删除原件 |
| 8 | `inspect_artifact` | `artifact_id`、可选分段序号与单次字符上限 | 只读按需分页/分段查看本人未删除原件（隐藏/公开均可）或任意同事未删除公开（`shareable`）原件纯文本/Markdown 内容；非纯文本且 `render_status == "ready"` 时引导改用 `view_artifact_pdf` | 同事隐藏（`private`）或已删除一律返回 `artifact_not_found`（不泄露存在性）；反馈明确标注归属人与透明度 |
| 9 | `manage_my_artifact` | 本人原件 `artifact_id`、动作（`set_visibility \| delete`）、可选 `visibility` | 语音管理本人原件：`set_visibility` 切换 `private`/`shareable`（切 `private` 自动收起同事 `show_artifact` 卡）；`delete` 写墓碑与内存删除标记、取消在途转换协程，经 `ArtifactService`/`ArtifactRenderService` 按 `artifact_id` 细粒度线程锁、`wait_for_artifact_cleanup` 非阻塞等待在途 OS 写线程 Future、取消/关闭后退出补偿清盘与 `withdrawn_at IS NULL` 回写校验彻底删净双轨文件（原件 + 渲染 PDF，杜绝孤儿 PDF 与复活 `ready` 且不阻塞事件循环，收起双端 `show_artifact` 卡） | 严格仅限操作本人原件；进度固定 `thinking / 正在整理文件`；删文件须主人明确指向具体文件 |
| 10 | `view_artifact_pdf` | `file_id`（原件 UUID v4）、可选 `page_number`（从 1 开始正整数，省略续看下一页） | 接入 `agent-core` 原生 `PDFViewer` + `build_pdf_view_registration`（`FoldableToolContent` 旧页自动折叠省 Token + `CachePool`）：`ready` 读 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`，`pending` 返回 `correctable` 提示稍候，`unsupported`/`failed` 若原件本身为合法 PDF 则回退读原件，否则给出不可读提示 | 每次查页、缓存命中、页面回读及生成文件名进度（`正在查看 PDF 文件：<filename>`）均经 `get_accessible_artifact` 实时鉴权；撤回共享或删除后绝不向同事返回文件名或页面；**严格仅挂前台个人 Wisp**（排除受限评估/冻结分身/矿工） |

### 2.2 组二 · 神经互联感知与协同脉络之脚（5 个，基于 `agent-core` 异步信箱与双层候选集收窄）

> 5 个前台 `a2a` 工具 `ToolProgress` 统一呈现「神经互联」有机脉络心智：`find_colleague_wisp`（`正在感知团队脉络`）、`view_colleague_candidates`（`正在聚焦相关节点`）、`send_wisp_message`（`正在与相关节点神经同步`）、`list_pending_relay`（`正在感应待回应脉络`）、`resolve_relay`（主/受限均为 `正在完成脉络回传`）；后台员工检索双工具、`update_guidance_note` 与 `report_user_need` 均严格保持静默 `thinking / 正在思考`。

| 序号 | 工具名 | 核心输入（概念字段） | 协同与存储落点 | 权限与失败边界 |
| --- | --- | --- | --- | --- |
| 11 | `find_colleague_wisp` | 自然语言线索 `description`、可选父结果句柄 `result_id` | 经可复用子 Agent（`app/agent/employee_finder/`，复用共享 `AgentRuntime` 临时无状态会话 + 模块级不可变单例 `FOREGROUND_EMPLOYEE_CACHE_POOL`）在单公司 `wisp_employees` 在职范围（排除本人）内递进收窄；`1~5` 人附内联预览并返 `result_id`，`>5` 人仅返 `result_id` 指引分页或精筛，`0` 命中不生成 `result_id` | 传入 `result_id` 时按父结果集回读 MySQL 权威状态并严守单调子集（全员失活返回 `0` 人，绝不退回全库）；失效句柄返回 `correctable`；**存在多候选歧义时必须先向主人确认，严禁猜人乱发**；预留 `extra_scope_tools` 供 Stage 3 Neo4j 图谱扩展 |
| 12 | `view_colleague_candidates` | `result_id`、`page`（默认 1）、`page_size`（1~20，默认 10） | 只读挂载 `FOREGROUND_EMPLOYEE_CACHE_POOL`，每次翻页实时回读 MySQL 最新在职状态并剔除中途停用记录 | 不具备写池权限；跨会话不可读取他人 `result_id`；页码越界或句柄失效返回 `correctable` |
| 13 | `send_wisp_message` | 目标 `to_employee_id`、可选 `correlation_id` / `parent_relay_id`、`intent`（**仅允许 `ask \| notify \| handoff`**，严禁 `reply \| close`）、脱敏 `summary`、`expected_items`、`no_reply_needed`、可选 `cited_artifact_ids` | 经 `agent-core` 异步信箱投递，并写入 MySQL `wisp_relays`（`notify` 须 `no_reply_needed=true` 直达 `closed`；`ask \| handoff` 须 `no_reply_needed=false` 入 `waiting_reply`；投递正文自动附带引荐公开原件文件名与 `artifact_id`） | **回复与关闭唯一入口为 `resolve_relay`**，禁止绕过；`cited_artifact_ids` 强制全部属于本人、未删除且 `visibility='shareable'`；超过 `WISP_MAX_HOPS`（默认 `3`）或非法组合一律硬拦截 |
| 14 | `list_pending_relay` | 可选 `status_filter`（`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed`）、`direction` | 只读查询 `wisp_relays` 中归属本 Wisp 的协同请求：未传状态过滤时**默认仅返回尚未关闭的请求**；显式按状态筛选时可查询对应状态（含本 Wisp 的 `closed` 记录） | 强制收发含 `owner_employee_id` 隔离；无匹配时明确返回空结果 |
| 15 | `resolve_relay` | `relay_id`、动作（`reply_direct \| request_owner_review \| reply_after_confirm \| close`）、回复摘要、`cited_note_ids`、可选 `cited_artifact_ids` | **回复与关闭的唯一入口**；更新 `wisp_relays` 五态闭环，提交后由宿主内部投递 `intent='reply'` 或 `'close'` 异步回执（附带引荐公开原件文件名与 `artifact_id`） | **`reply_direct` 仅限在绑定当前 `relay_id` 的受限评估视图执行**（`cited_note_ids` 与 `cited_artifact_ids` 至少一项非空），同事务按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加锁校验并写 `owner_notified_at`；**`request_owner_review` / `close` 携带非空 `cited_artifact_ids` 在幂等快路径之前硬拒绝**；失败回滚不外发；关闭终态幂等 |

### 2.3 组三 · 个人台账精确回忆之脚（1 个，仅查本人 MySQL 台账，零图依赖）

| 序号 | 工具名 | 核心输入（概念字段） | 查询范围与返回 | 权限与失败边界 |
| --- | --- | --- | --- | --- |
| 16 | `recall_my_context` | 关键词、标签集合、可见性过滤或 UTC 时间窗 | 仅精确检索 MySQL 中**归属当前主人**的未撤回 `wisp_work_notes` 轻索引、`wisp_artifacts` 元数据与近期 `wisp_relays`（长期语义回忆走 `hy-memory`） | **强制 `owner_employee_id` 隔离**；已删除原件与已撤回笔记永不召回；协同自动评估受限上下文（3 定制 + `finish_task` = 4）中服务端**硬覆写笔记与原件均为 `visibility='shareable'`、`withdrawn_at IS NULL`、原件零读盘且 `include_relays=False`**，需要读 Markdown 笔记正文时须调硬锁只读的 `read_shareable_work_note`（绝不返回 `private` 笔记/原件或其他同事传话；主人主会话正常召回能力不变） |

### 2.4 可复用员工检索子 Agent 双层架构与内外层工具清单（`app/agent/employee_finder/`）

为支持复杂自然语言人称描述与大花名册下的递进收窄，前台个人 Wisp 与后台 Stage 2 共用 `app/agent/employee_finder/`（复用共享 `AgentRuntime` 创建无状态临时会话，`persist_new_nodes=False`、`PromptOptions(workspace=False)`、`DISABLED_FINDER_INBOX_POLICY`、`finally` 关闭会话与工作集，零 Neo4j 耦合、零自研工具循环）。

- **外层工具清单（4 个，操作 `result_id` 会话级句柄）**：
  - 前台个人 Wisp（绑定模块级不可变单例 `FOREGROUND_EMPLOYEE_CACHE_POOL`，`scope="session"`、`capacity=16`，仅在职且排除本人）：`find_colleague_wisp`（读写池）、`view_colleague_candidates`（仅读池）。
  - 后台 Stage 2（绑定模块级不可变单例 `BACKSTAGE_EMPLOYEE_CACHE_POOL`，`scope="session"`、`capacity=16`，支持 `include_inactive` 与 `cutoff_at`）：`search_employees`（读写池）、`view_employee_candidates`（仅读池）。
- **内层子 Agent 原子工具清单（8 个，操作单次检索 `scope_id` 工作集）**：

| 序号 | 工具名 | 核心参数 | 职责与边界 |
| --- | --- | --- | --- |
| 1 | `list_departments` | 可选 `scope_id` | 统计当前允许范围内各部门及人数分布，供宽搜摸底 |
| 2 | `search_by_department` | `keyword`、`exact=False`、可选 `scope_id` | 按部门精确/模糊匹配，默认 `limit=None` 保留允许集内全部匹配成员并产出新 `scope_id` |
| 3 | `search_by_name` | `keyword`、`exact=False`、可选 `scope_id` | 按 `display_name` 精确/模糊匹配，默认 `limit=None` 保留允许集内全部匹配成员并产出新 `scope_id` |
| 4 | `search_by_alias` | `keyword`、`exact=False`、可选 `scope_id` | 解析 `aliases_json` 后执行大小写不敏感精确/子串匹配，默认 `limit=None` 保留全量匹配并产出新 `scope_id` |
| 5 | `search_by_title` | `keyword`、`exact=False`、可选 `scope_id` | 按 `title` 精确/模糊匹配，默认 `limit=None` 保留允许集内全部匹配成员并产出新 `scope_id` |
| 6 | `list_recent_collaborators` | 可选 `anchor_employee_id`、`limit=20`、可选 `scope_id` | 查 `wisp_relays` 近期协作同事（前台强制锚定主人本人、禁跨主人；后台严守 `cutoff_at`），产出新 `scope_id` |
| 7 | `combine_candidate_scopes` | `scope_ids`（2~10 个）、`mode`（`intersect \| union`） | 对已有 `scope_id` 求交集或并集，严格受 `⊆ initial_allowed_ids` 单调上界约束，产出新 `scope_id` |
| 8 | `submit_employee_search` | 可选 `scope_id`、`ordered_employee_ids`（≤200）、`match_reasons`、`explanation` | 校验均属允许集与 `scope_id` 后暂存最终结果（附 R1 自定义 `parser` 与执行器失败撤销）；另通过 `extra_scope_tools` 预留 Stage 3 Neo4j 图谱扩展位 |

- **`scope_id` 与 `result_id` 边界**：
  - `scope_id` 仅存于单次子 Agent 检索期内存 `EmployeeCandidatePool`（`capacity=32`，严格 `⊆ initial_allowed_ids`），用于组合与递进收窄，随 `finally` 关闭即销毁，绝不暴露至外层会话；
  - `result_id` 存入模块级不可变单例 `CachePool`（`scope="session"`，由 `agent-core` `SessionCacheScopes` 按 `(owner, tree_id)` 自动隔离；LRU 驱逐时置 `closed=True`），跨多轮供 `view_*_candidates` 分页或再次传给 `find_colleague_wisp` / `search_employees` 收窄，且每次翻页与精筛均实时回读 MySQL 权威状态。
- **宽搜完整保留与有界预览区别**：
  - **数据集合完整**：内层 4 个 `search_by_*` 工具默认 `limit=None`，在允许范围内保留**全部**匹配员工并给出准确计数（仓储显式传正整数 `limit` 时仍按显式上限返回）；`submit_employee_search` 若通过 `scope_id` 整集提交（`ordered_employee_ids=[]`）会完整提交该集合全部成员（显式指定 `ordered_employee_ids` 列表时保留 `200` 条上限）；外层 `list_by_ids` 按 500 分片回读，确保超 500 人花名册在组合、分页与二次精筛时绝不静默漏人。
  - **展示文本有界**：内层工具回执文本仅预览前 `10` 人并标明总人数；外层检索在 `1~5` 人时附内联摘要与 `result_id`，超过 `5` 人时仅返回 `result_id` 与总人数并引导模型通过 `view_*_candidates`（每页 `1~20`，默认 `10`）分页查看或继续传 `result_id` 精筛。

---

## 3. Wisp-to-Wisp 协同协议与方案 A（保守透明）安全护栏

### 3.1 方案 A（保守透明，已拍板）

针对跨同事 Wisp 协同，系统已拍板采用**方案 A（保守透明）**：

- **允许直接回复（须同时满足全部条件）**：
  1. 所需内容**全部**来自员工 B 明确标记为 `visibility = 'shareable'` 且未撤回的 `wisp_work_notes` 客观事实笔记（正文存平面 3 Markdown 文件），或本人未删除且公开（`visibility = 'shareable'`）的原件元数据（原件零读盘）；协同自动评估运行在独立无私有历史的受限评估上下文（`prompt_options=PromptOptions(workspace=False)`、`dynamic_context_provider=None`、仅暴露 **3 定制 + `finish_task` = 4**：受限 `recall_my_context` 轻索引、硬锁 `shareable` 只读的 `read_shareable_work_note`、绑定当前 `relay_id` 的受限 `resolve_relay`，严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`），硬覆写 `recall_my_context` 仅查 `shareable` 笔记轻索引及可选 `shareable` 原件元数据且 `include_relays=False`，**`reply_direct` 仅允许在此受限视图执行**（`cited_note_ids` 与 `cited_artifact_ids` 至少一项非空），同事务按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加 `FOR SHARE` 锁校验直至提交；
  2. 不涉及任何新请求、不确定信息、`private` 笔记、隐藏（`private`）或敏感原件，也不涉及工期排期、审批放行、资源分配或人事承诺；
  3. `Wisp B` 回复 `Wisp A` 后，**必须**同步向员工 B 留下可读的透明通知（写入 `owner_notified_at`，记录谁来问、答复摘要、引用 `cited_note_ids` / `cited_artifact_ids`（附公开原件文件名）与 `correlation_id`）。
- **必须转交主人确认（默认兜底路径）**：
  - 凡未满足上述任一条件（含新请求、信息缺失/存疑、触及 `private` 笔记或隐藏/敏感原件、涉工期/审批/资源/人事承诺），`Wisp B` **严禁代答或拍板**，必须将请求状态置为 `pending_owner_review`，整理脱敏摘要转告员工 B（语音在线空闲或自然停顿时按**锁链根行串行化单次抢占协议**轻声开口问讯，详见 [合适时机主动开口问讯契约](wisp-context-and-interaction.md#43-合适时机主动开口问讯契约含状态机) 与 [wisp-mysql-schema.md §3.3](../data/wisp-mysql-schema.md#33-wisp_relays-五态迁移表)），**经员工 B 明确确认后**再由 `Wisp B` 回复 `Wisp A` 并置 `answered_confirmed`。

### 3.2 三条不可逾越安全护栏

1. **隐私与口风隔离**：`visibility = 'private'` 笔记、`workspace`、`hy-memory` 个人记忆、员工情绪牢骚与隐藏（`private`）或敏感原件，**绝不跨 Wisp 外泄**（服务端在 `cited_note_ids` / `cited_artifact_ids` 门禁与投递校验处双重拦截，不仅依赖提示词约束）。
2. **人机权责与零虚假承诺**：未经当前主人明确确认，`Wisp` 不得代为答应任何排期、交付节点、放行、审批、预算资源或人事决定，也不得做出虚假承诺或编造不存在的依据。
3. **防互聊死循环与限流**：同一协同会话通过全局 `correlation_id` 串联，每次转发递增 `hop_count` 并强制受 `WISP_MAX_HOPS`（默认 `3`）上限约束；支持 `no_reply_needed` 与 `intent = close` 显式终结态，**禁止无信息增量的礼貌客套往返**。

### 3.3 方案 A 协同闭环时序图

```mermaid
sequenceDiagram
    participant EmpA as 员工 A
    participant WispA as 个人 Wisp A
    participant WispB as 个人 Wisp B
    participant EmpB as 员工 B

    EmpA->>WispA: 提出跨同事协作问题或交接诉求
    WispA->>WispA: 调用 find_colleague_wisp 定位目标（歧义先向 A 确认）
    WispA->>WispB: 调用 send_wisp_message 投递异步协同（correlation_id, hop_count）

    alt 仅涉已标 shareable 的笔记或公开原件元数据（3 工具隔离评估上下文，原件零读盘）
        WispB->>WispB: 受限 recall_my_context 查 shareable 轻索引 + read_shareable_work_note 只读 Markdown 正文（禁 private/禁无关传话）
        WispB->>WispA: 调用 resolve_relay(reply_direct) 同事务加锁校验 cited_note_ids/cited_artifact_ids 提交后回复
        WispB-->>EmpB: 必须留下透明通知（含公开原件文件名与 ID）并写 owner_notified_at
        WispA-->>EmpA: 呈现回复结果并标注来源为员工 B 的共享笔记或公开原件
    else 涉新请求、不确定信息、private/敏感原件或工期/审批/资源承诺
        WispB->>WispB: 严禁代答，将协同置为 pending_owner_review
        WispB->>EmpB: 小红点卡片及锁链根行抢占成功的唯一赢家单次轻声问讯（voice_reminded_at）
        EmpB-->>WispB: 员工 B 审核确认答复内容或拒绝/补充信息
        WispB->>WispA: 调用 resolve_relay(reply_after_confirm 或 close) 回复（answered_confirmed/closed）
        WispA-->>EmpA: 呈现经员工 B 确认的正式答复
    end
```

---

## 4. 平面 2 首版五表 MySQL 台账与解耦边界（预留给后置阶段）

阶段一平面 2 定稿为 **MySQL 8.4 LTS** 与 `agent-core` 5 张框架表同库分前缀共存：自首版 5 张核心 `wisp_*` 表起，现已演进为 **11 张 `wisp_*` 业务表**（合计 **16 张表**；完整字段、DDL 与状态机详见 [wisp-mysql-schema.md](../data/wisp-mysql-schema.md)）。原始交互轨迹由 `agent-core` 的 `records` 表统一留痕，不单建 `wisp_tenants`、`wisp_raw_interactions` 或 `wisp_audit_logs`；下表列出前台核心 5 表（其余 6 张 PIN、事件链 DAG 与引用表见数据契约）：

| MySQL 8.4 业务表 | 职责定位 | 主要写入主体 | 核心隔离与溯源键 | 关键状态 / 生命周期约束 |
| --- | --- | --- | --- | --- |
| `wisp_employees` | 单公司员工花名册、Wisp 树映射与语音免打扰开关 | 管理/同步流程与员工偏好 | `employee_id`、`auth_subject`、`wisp_tree_id` | `status`（`active \| inactive \| suspended`）、`voice_dnd` |
| `wisp_artifacts` | 上传原件元数据、透明度控制与 10 个标准 PDF 渲染件元数据列（迁移 `010-artifact-rendered-pdf.sql`，暂未实机自动执行；双轨本体存平面 3：`DATA_DIR/artifacts/` 恒存原件、惰性 `DATA_DIR/artifacts_rendered/` 存渲染 PDF） | 宿主上传登记、自动转换管线（`artisan_conch` / `wisp-ingest`）、本人切换透明度与删除 | `employee_id`、`artifact_id` | 默认隐藏（`visibility = 'private'`），本人可切换 `shareable` 公开；`render_status` 5 态（`skipped \| pending \| ready \| unsupported \| failed`）；`GET /artifacts/{id}/download` 与 `show_artifact` 100% 恒发原件；删除与写渲染 PDF 经 `ArtifactService` / `ArtifactRenderService` 按 `artifact_id` 细粒度线程锁、内存删除标记、`wait_for_artifact_cleanup` 非阻塞等待在途 OS 写线程 Future、退出补偿清盘及数据库 `withdrawn_at IS NULL` 回写校验多层协同，彻底杜绝孤儿 PDF 或复活 `ready` 且不阻塞事件循环 |
| `wisp_work_notes` | 个人 Markdown 工作笔记 20 列轻索引表（移除 `content` 大字段，新增 `relative_path`、`active_path` STORED 生成列 + `uq_work_notes_emp_active_path`、`title`、`description`、`sha256`、`size_bytes`、`line_count`；正文单一事实来源存平面 3 `DATA_DIR/work_notes/<employee_id>/<relative_path>`） | `create_work_note`、`edit_work_note`、`manage_work_note`、前端轻开关/`POST /correct`/`DELETE`（迁移 `009-work-notes-filesystem.sql`） | `employee_id`、`note_id`、`relative_path`、`active_path`、`idempotency_key` | `visibility` 默认 `private`；活跃路径唯一约束、活文档原地覆写递增 `version`、删除写 `withdrawn_at` 墓碑并物理删盘及清理空子目录 |
| `wisp_relays` | 跨 Wisp 异步协同消息流水、提醒去重与待办闭环 | `send_wisp_message`、`resolve_relay`、语音提醒服务 | `correlation_id`、`from_employee_id`、`to_employee_id` | 5 态（`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed`）；`cited_note_ids_json`、`cited_artifact_ids_json`、`owner_notified_at`、`voice_reminded_at`、`version` |
| `wisp_guidance_notes` | Guidance Box 任务箱（5 状态机 + 冷却限流 + 巡检） | 后台/冻结分身/矿工写入；前台经原生 `RequestGuidance` 认领并由静默 `update_guidance_note` 回写进展 | `guidance_id`、`employee_id`、`dedup_key` | 5 态（`pending \| in_progress \| done \| failed \| expired`）；`WISP_GUIDANCE_INJECT_MAX_PER_TURN`（默认 2）限流、`source="business"` 禁用注入、自动巡检与 `version` 乐观锁 |

> **后台冻结分身与 `relay_miner` 适配边界：** 后台冻结分身以 `read_owner_work_notes` 返回轻目录并新增 `inspect_owner_work_note` 读取正文（严守 `cutoff_at`；默认可写分身保持 **7 定制 / 11 总计**；只读矿工分身保持 **6 定制 / 10 总计**，**严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`**）。`relay_miner` 的 `peek_employee_work_notes` 兼容新轻索引与有界磁盘摘录，DAG 边理由防泄覆盖 `title` / `description` / `content`。
>
> **阶段边界声明：** 本文不设计任何后台本体建图多 Agent（史官/园丁/ROI 诊断）的内部逻辑、提示词、状态机或本体论写入工具。本体论建设当前延后；未来后置阶段仅允许通过只读 / 异步订阅方式消费上述业务表与 `records`（及未删除的平面 3 原件与 Markdown 笔记，隐藏或敏感原文受脱敏守卫拦截），并按 [企业本体论存储架构与数据契约](../data/ontology-storage.md) 写入平面 1（Neo4j）。

---

## 5. 非功能边界、审计要求与待确认事项

### 5.1 安全隔离、审计与延迟约束

- **单公司强隔离与防越权**：`wisp_work_notes`、`wisp_artifacts` 与 `recall_my_context` 必须严格校验服务端注入的 `employee_id = owner_employee_id`（`list_public_artifacts`、`inspect_artifact` 与 `view_artifact_pdf` 对同事仅开放未删除 `visibility='shareable'` 原件，其中 `view_artifact_pdf` 在查页、缓存命中、页面回读及生成文件名进度时均实时鉴权，撤回共享或删除后即刻拒绝且零泄露）；`wisp_relays` 强制校验收发双方包含 `owner_employee_id`；`cited_note_ids` / `cited_artifact_ids` 门禁与跨员工越权须配套自动化测试。
- **留痕与私有审计留存**：原始对话由 `agent-core` `records` 表统一留痕；笔记纠偏/撤回与协同流转通过逻辑撤回（`withdrawn_at`）及时间戳保留，严禁物理抹除；原件删除按本人意愿执行墓碑标记并与渲染服务多层协调删盘（`ArtifactService` 与 `ArtifactRenderService` 通过按 `artifact_id` 细粒度线程锁、内存删除标记、`wait_for_artifact_cleanup` 非阻塞等待在途 OS 写线程 Future、取消/关闭后线程退出补偿清盘及数据库 `withdrawn_at IS NULL` 回写校验协同，彻底杜绝并发删除留存孤儿 PDF 或复活 `ready` 且不阻塞事件循环），删除后不可再读；模型纠错清理仅清除临时纠错上下文，不删除私有审计。
- **语音首字低延迟预算**：前台同步对话与语音回复路径严禁执行耗时批处理、全量文档解析或图数据库查询；复杂协同均经 `agent-core` 异步信箱解耦排队；`hy-memory` `on_turn_complete(run_evolve=True)` 须在轮后收尾阶段异步执行而不阻塞语音首字。

### 5.2 待确认事项

| 待确认项 | 当前状态 | 负责方 |
| --- | --- | --- |
| 平面 2 关系型治理库选型与 DDL 契约 | **已确认**：`MySQL 8.4 LTS` 与 `agent-core` 5 表共库，已演进为 11 张 `wisp_*` 业务表（合计 16 表；`wisp_work_notes` 为 20 列轻索引表，`wisp_artifacts` 新增 10 个标准 PDF 渲染件元数据列），完整定义见 [wisp-mysql-schema.md](../data/wisp-mysql-schema.md)（已沉淀 `wisp-deploy/mysql/init/002-wisp-schema.sql` 与 `001`~`010` 幂等迁移，`009`/`010` 暂未在实机业务库 `wisp` 自动执行） | 架构组 |
| `wisp_relays` 的 `max_hops` 默认值与语音主动提醒冷却窗 | **已确认初始默认值**：`WISP_MAX_HOPS=3`、`WISP_VOICE_COOLDOWN_SECONDS=5`（真实压测后再调优） | 产品/架构组 |
| 前台文字/语音 API、SSE 与 WebSocket 契约（与 `wisp-fe`、`presence` 对齐） | 待前后端联调确认 | 待指定 |
| 前台个人 Wisp 的 LLM 与 `hy-memory` LLM / Embedding 模型、向量维度与语音首字延迟指标 | 待模型/产品负责人确认 | 待指定 |
| `presence` 的 Library-First 集成契约、版本策略与实听字数回执字段（注：`agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75` 标准包依赖与唯一底层运行时已确认，不再列为待确认项） | 待架构负责人确认 | 待指定 |
| 后置阶段后台本体建图多 Agent 与本体论 `RegisteredTool` 插件 | 延后规划，本阶段不展开 | 待指定 |
