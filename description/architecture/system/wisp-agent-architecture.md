# 前台个人 Wisp 系统架构与协同契约

> **文档状态说明：** 本契约定义 `灵犀（Wisp）后端服务`（`wisp-be`）阶段一「前台个人 Wisp」的系统定位、工具契约、跨同事协同协议与前后台解耦边界。上下文 5 层装配、三层记忆细节与语音主动提醒见 [前台个人 Wisp 上下文、交互与工具精确契约](wisp-context-and-interaction.md)，首版 5 表数据契约见 [前台个人 Wisp MySQL 8.4 五表数据契约](../data/wisp-mysql-schema.md)。文中严格区分：
>
> - **已确认架构决策**：**单公司独立部署**（无 `wisp_tenants` 与阶段一冗余 `tenant_id`，唯一业务隔离键为服务端可信注入的 `owner_employee_id`）；统一端口与访问路径（开发端口 `10000` / 业务 API 前缀 `APP_PATH_PREFIX=/artisan-engine/wisp/api`，无 `/dev` 前缀，容器探针保留根 `/health`）；每位员工唯一常驻个人 Wisp；三层记忆与台账采用**选法 A**（`workspace_*` + `agent_core.hy_memory` `preset='full'`，开启 `allow_current_turn_archive=True` 与轮后 `on_turn_complete(run_evolve=True)` + MySQL `wisp_work_notes`）并严守「落账不替代 + 协同不读脑」两条铁律；平面 2 选用 **`MySQL 8.4 LTS`** 与 `agent-core[mysql]` 5 张框架表同库分前缀共存，首版业务表固定 **5 张**（含 `wisp_guidance_notes`，合计 **10 张表**）；Wisp-to-Wisp 协同采用**方案 A（保守透明）**且直答强校验 `cited_note_ids`；前台精简为 **3 组 8 个 Wisp 业务工具**（原 `attach_artifact` 演化为前端上传 + 宿主自动落盘登记/隔离 + `inspect_artifact`）；**前台个人 Wisp 零 Neo4j 耦合**；默认 `WISP_MAX_HOPS=3` 与语音主动提醒冷却窗 `WISP_VOICE_COOLDOWN_SECONDS=5`（`voice_reminded_at` 单次去重）；强制以标准 Python 包依赖接入 **`agent-core[mysql,hy-memory]` 作为唯一底层运行时**（`agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`，严禁自研工具循环、会话状态机或信箱调度器）。
> - **尚未落地 / 待确认约定**：本文为系统架构契约，尚未在 `app/` 编写代码，也不涉及后台本体构建多 Agent（史官/园丁/ROI 诊断）的任何内部逻辑、提示词或本体论写入工具（未来冻结分身专属窄写入工具 `leave_guidance_note` 仅预留写 `wisp_guidance_notes` 边界，前台 `dynamic_context_provider` 自动注入并在顺口问完后标记 `consumed`）。前端 API / WebSocket 细则、`presence` 集成契约与版本策略、前台 LLM 及 `hy-memory` LLM/Embedding 模型与维度选型、以及后置阶段后台消费调度仍待后续任务确认。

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
    WispA -->|"自动留痕与工具读写"| Plane2["平面 2：MySQL 8.4（agent-core 5 表 + wisp 5 表）"]
    WispB -->|"自动留痕与工具读写"| Plane2
    WispA -->|"前端上传与敏感隔离"| Plane3["平面 3：原件存储与 Sealed Holding Area"]
    WispB -->|"前端上传与敏感隔离"| Plane3
    Plane2 -.->|"后置阶段消费（本阶段不实现）"| BackAgents["幕后本体多 Agent（本阶段不设计）"]
    Plane3 -.->|"审批放行后后置消费（本阶段不实现）"| BackAgents
    BackAgents -.->|"后置阶段写入（前台零耦合）"| Plane1["平面 1：Neo4j 本体图谱（延后）"]
```

### 1.1 Library-First 复用边界与零图耦合铁律

| 组件 / 依赖 | 阶段一职责边界 | 硬性约束 |
| --- | --- | --- |
| **`presence`** | 负责语音采集、VAD 停顿与打断检测、实听字数回执、回声过滤、分句播报与断线重连 | 零 LLM 调用、零数据库依赖、零 `.env` 读取 |
| **`agent-core`** | **唯一底层运行时**：以标准 Python 包依赖接入 `agent-core[mysql,hy-memory]`（导入模块 `agent_core`），承担常驻会话/实例管理、工具注册、异步信箱、`workspace_*` 短期工作脑、`MySQLStorage` 轨迹留痕与 `hy-memory` `preset='full'` 长期记忆 | 强制复用 `agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`；严禁复制粘贴源码，严禁自研工具循环、会话状态机或信箱调度器；**关闭内置 `search_memory`、`view_memory_query` 与 `auto_index_memory=False`，且 `Models.embedding=None`** |
| **平面 2 / 平面 3** | MySQL 8.4 共库（`agent-core` 5 张框架表 + 首版 5 张 `wisp_*` 业务表，含 `wisp_guidance_notes`）承接轨迹留痕、花名册、工作笔记、原件元数据、协同流水与小纸条提示；平面 3 承接原件隔离暂存 | **单公司部署，唯一业务隔离键为服务端可信注入的 `owner_employee_id`**（无 `wisp_tenants` 与阶段一冗余 `tenant_id`） |
| **平面 1（Neo4j）** | **不参与前台个人 Wisp 链路**（本体论建设当前延后；未来仅由后置阶段消费平面 2/3 台账后写入，见 [ontology-storage.md](../data/ontology-storage.md)） | **前台个人 Wisp 零 Neo4j 依赖，严禁在前台工具或同步链路直接读写图库** |

> **`agent-core` 唯一底层运行时硬约束（已确认）：**
>
> 1. **标准包依赖接入**：后续必须以标准 Python 包依赖方式引入 `agent-core[mysql,hy-memory]`（`pyproject.toml` 包名 `agent-core`，导入模块 `agent_core`；支持从 GitHub `origin/main` 或本地 editable / wheel 安装），**严禁复制粘贴 `agent-core` 源码进 `wisp-be`**。
> 2. **唯一运行时组件绑定**：强制指定 **`agent_core.AgentRuntime` + `agent_core.InboxPolicy` + `agent_core.RegisteredTool`** 为前台个人 Wisp 的唯一底层运行时——每位员工专属 Wisp 对应 `AgentRuntime` 管理的常驻会话/实例；跨 Wisp 异步协同投递与回答前信箱检查直接复用 `InboxPolicy`。
> 3. **宿主职责边界与硬禁区**：**严禁自研工具循环（Tool Loop）、会话状态机（Session State Machine）或信箱调度器（Inbox Scheduler）**；`wisp-be` 仅负责宿主层可信身份注入（`owner_employee_id`）、平面 2 五表台账读写、方案 A 协同策略与 `cited_note_ids` 校验、轮后 `await user_memory.on_turn_complete(run_evolve=True)` 回调及 `presence` 语音桥接。

---

## 2. 前台个人 Wisp 的 3 组 8 个精简「手和脚」（工具契约）

为避免工具泛滥引发模型选型混乱与延迟膨胀，前台个人 Wisp 业务工具收敛为 **3 组 8 个原子工具**（组一 **3 个** + 组二 **4 个** + 组三 **1 个** = **8 个**）；另行复用 `agent-core` 内置 `workspace_*`（3 个）、`hy-memory` `preset='full'`（8 个）、`read_inbox_messages` 与 `finish_task`（详见 [前台个人 Wisp 上下文、交互与工具精确契约 §3](wisp-context-and-interaction.md#3-初步工具集合精确契约3-组-8-个-wisp-业务工具--agent-core-复用工具)）。

> **宿主自动留痕、三层记忆两条铁律与统一治理要求：**
>
> - **自动留痕与附件自动登记**：每一轮原始文字或语音转写由 `agent-core` `MySQLStorage`（`records` 表）自动落盘留痕；前端上传文件由宿主自动落盘平面 3、登记 `wisp_artifacts`（默认 `approval_status='pending'`）并随本轮消息挂轻量引用（媒体件可同步绑定 `AttachmentReference`，扩展元信息与办公文档经 `supplemental` 数据块轻量注入），不再由模型调用上传工具。
> - **两条不可逾越铁律（选法 A）**：(1) **落账不替代**——员工真实工作事实、操作、诀窍、流程与决定必须写入 MySQL `wisp_work_notes`，不能只留在 `workspace` 或 `hy-memory`；(2) **协同不读脑（程序级硬隔离）**——`source="business"` 协同自动评估在独立无私有历史的隔离评估上下文中运行（宿主传公开参数 `prompt_options=PromptOptions(workspace=False)` 并知晓禁用工作区不清历史、保持 `dynamic_context_provider=None`、裁剪 `workspace_*`/`hy-memory` 等工具，并对 `recall_my_context` 硬覆写 `visibility='shareable'`、`withdrawn_at IS NULL`、`include_artifacts=False`、`include_relays=False`），服务端绑定当前 `relay_id` 且 `reply_direct` **仅允许在此受限视图中执行**（主会话仅处理主人明确确认），同事务锁定目标行并对 `cited_note_ids` 按 `note_id ASC` 加锁当前读校验，持锁至提交成功后才外发。
> - **统一运行时注册契约**：**3 组 8 个前台业务工具统一通过 `agent_core.RegisteredTool`（配合 `ToolRegistry` 与 `FeedbackOnlyHook`）注册**，实现结构化结果与模型可读正文分离。
> - **可信身份注入**：所有工具归属主体 `owner_employee_id` 均由服务端从可信会话强制注入，**严禁在参数 Schema 中暴露或信任模型自传身份字段**。
> - **规范对齐**：遵循 [提示词工程规范](../../standard/prompt-engineering.md#3-工具参数描述)、[工具反馈渲染规范](../../standard/tool-feedback.md) 与 [多轮 Agent 上下文与记忆管理规范](../../standard/agent-context-management.md)。

### 2.1 组一 · 快速记录与原件查看之手（3 个，写平面 2 / 读平面 3）

| 序号 | 工具名 | 核心输入（概念字段） | 存储落点与默认行为 | 权限与失败边界 |
| --- | --- | --- | --- | --- |
| 1 | `append_work_note` | 提炼要点正文、类别、`tags`、`visibility`（`private \| shareable`）、可选幂等键 | 写入 MySQL `wisp_work_notes`；**`visibility` 默认 `private`**；宿主自动绑定 `source_task_id` / `source_message_id`、UTC 时间戳与幂等键 | 仅写当前主人笔记；`UNIQUE(employee_id, idempotency_key)` 防重；参数非法就近返回 `correctable` |
| 2 | `inspect_artifact` | `artifact_id`、可选页码/分段序号与单次字符上限 | 只读按需分页/分段查看宿主已登记至 `wisp_artifacts`（原件在平面 3）的**本人**原件内容（取代原 `attach_artifact`） | 强制校验 `employee_id = owner_employee_id` 且未撤回；`approval_status='pending'` 隔离原件**严禁外泄至跨 Wisp 协同或后续入图** |
| 3 | `mark_correction_or_withdraw` | 目标笔记引用、动作（`correct \| withdraw`）、纠偏正文或原因 | 在 `wisp_work_notes` 写入 `supersedes_note_id` 纠偏新记录或标记 `withdrawn_at`；**不物理抹除历史** | 仅允许当前主人操作本人记录；撤回后立即退出 `recall_my_context` 与共享池；乐观锁并发保护，重复撤回幂等 |

### 2.2 组二 · Wisp-to-Wisp 协同传话之脚（4 个，基于 `agent-core` 异步信箱）

| 序号 | 工具名 | 核心输入（概念字段） | 协同与存储落点 | 权限与失败边界 |
| --- | --- | --- | --- | --- |
| 4 | `find_colleague_wisp` | 查询关键词（姓名、别名、部门或岗位）、可选部门 | 只读检索**单公司** `wisp_employees` 花名册，返回在职候选信息（不含 `auth_subject` / `wisp_tree_id`） | **存在多候选歧义时必须先向主人确认，严禁猜人乱发** |
| 5 | `send_wisp_message` | 目标 `to_employee_id`、可选 `correlation_id` / `parent_relay_id`、`intent`（**仅允许 `ask \| notify \| handoff`**，严禁 `reply \| close`）、脱敏 `summary`、`expected_items`、`no_reply_needed` | 经 `agent-core` 异步信箱投递，并写入 MySQL `wisp_relays`（`notify` 须 `no_reply_needed=true` 直达 `closed`；`ask \| handoff` 须 `no_reply_needed=false` 入 `waiting_reply`） | **回复与关闭唯一入口为 `resolve_relay`**，禁止绕过；续聊须校验父记录同 `correlation_id`、参与方归属与非待回复接收方；超过 `WISP_MAX_HOPS`（默认 `3`）或非法组合一律硬拦截 |
| 6 | `list_pending_relay` | 可选 `status_filter`（`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed`）、`direction` | 只读查询 `wisp_relays` 中归属本 Wisp 的协同请求：未传状态过滤时**默认仅返回尚未关闭的请求**；显式按状态筛选时可查询对应状态（含本 Wisp 的 `closed` 记录） | 强制收发含 `owner_employee_id` 隔离；无匹配时明确返回空结果 |
| 7 | `resolve_relay` | `relay_id`、动作（`reply_direct \| request_owner_review \| reply_after_confirm \| close`）、回复摘要、`cited_note_ids`（直答必填非空） | **回复与关闭的唯一入口**；更新 `wisp_relays` 五态闭环，提交后由宿主内部投递 `intent='reply'` 或 `'close'` 异步回执 | **`reply_direct` 仅限在绑定当前 `relay_id` 的受限评估视图执行**（主会话禁 `reply_direct`，仅处理主人明确确认的 `reply_after_confirm` 或 `close`），同事务锁定目标行并对 `cited_note_ids` 按 `note_id ASC` 加锁当前读校验（`visibility='shareable' AND withdrawn_at IS NULL`）持锁至提交，并写 `owner_notified_at`；失败回滚不外发；关闭终态幂等 |

### 2.3 组三 · 个人台账精确回忆之脚（1 个，仅查本人 MySQL 台账，零图依赖）

| 序号 | 工具名 | 核心输入（概念字段） | 查询范围与返回 | 权限与失败边界 |
| --- | --- | --- | --- | --- |
| 8 | `recall_my_context` | 关键词、标签集合、可见性过滤或 UTC 时间窗 | 仅精确检索 MySQL 中**归属当前主人**的未撤回 `wisp_work_notes`、`wisp_artifacts` 元数据与近期 `wisp_relays`（长期语义回忆走 `hy-memory`） | **强制 `owner_employee_id` 隔离**；已撤回（`withdrawn_at IS NOT NULL`）记录永不召回；协同自动评估受限上下文中服务端**硬覆写 `visibility='shareable'`、`include_artifacts=False`、`include_relays=False`**（保持主人主会话正常召回能力不变）；严禁查他人台账或访问 Neo4j |

---

## 3. Wisp-to-Wisp 协同协议与方案 A（保守透明）安全护栏

### 3.1 方案 A（保守透明，已拍板）

针对跨同事 Wisp 协同，系统已拍板采用**方案 A（保守透明）**：

- **允许直接回复（须同时满足全部条件）**：
  1. 所需内容**全部**来自员工 B 明确标记为 `visibility = 'shareable'` 且未撤回（`withdrawn_at IS NULL`）的 `wisp_work_notes` 客观事实笔记；协同自动评估运行在独立无私有历史的受限评估上下文（宿主传公开参数 `prompt_options=PromptOptions(workspace=False)` 并知晓禁用工作区不清历史、保持 `dynamic_context_provider=None`、裁剪 `workspace_*`/`hy-memory`，硬覆写 `recall_my_context` 仅查 `shareable` 且 `include_artifacts=False`、`include_relays=False`），服务端绑定当前 `relay_id` 且 **`reply_direct` 仅允许在此受限视图执行**（主会话仅处理主人明确确认），同事务加锁校验 `cited_note_ids` 全部合法并持锁至提交；
  2. 不涉及任何新请求、不确定信息、`private` 笔记、Sealed Holding Area 原件，也不涉及工期排期、审批放行、资源分配或人事承诺；
  3. `Wisp B` 回复 `Wisp A` 后，**必须**同步向员工 B 留下可读的透明通知（写入 `owner_notified_at`，记录谁来问、答复摘要、引用 `cited_note_ids` 与 `correlation_id`）。
- **必须转交主人确认（默认兜底路径）**：
  - 凡未满足上述任一条件（含新请求、信息缺失/存疑、触及 `private` 笔记或隔离原件、涉工期/审批/资源/人事承诺），`Wisp B` **严禁代答或拍板**，必须将请求状态置为 `pending_owner_review`，整理脱敏摘要转告员工 B（语音在线空闲或自然停顿时按**锁链根行串行化单次抢占协议**轻声开口问讯，详见 [合适时机主动开口问讯契约](wisp-context-and-interaction.md#43-合适时机主动开口问讯契约含状态机) 与 [wisp-mysql-schema.md §3.3](../data/wisp-mysql-schema.md#33-wisp_relays-五态迁移表)），**经员工 B 明确确认后**再由 `Wisp B` 回复 `Wisp A` 并置 `answered_confirmed`。

### 3.2 三条不可逾越安全护栏

1. **隐私与口风隔离**：`visibility = 'private'` 笔记、`workspace`、`hy-memory` 个人记忆、员工情绪牢骚与 Sealed Holding Area 未审批原件，**绝不跨 Wisp 外泄**（服务端在 `cited_note_ids` 门禁与投递校验处双重拦截，不仅依赖提示词约束）。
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

    alt 仅涉已标 shareable 且未撤回的 wisp_work_notes 事实（隔离评估上下文）
        WispB->>WispB: 受限 recall_my_context 硬覆写仅查 shareable（禁附件/禁无关传话/无 workspace/hy-memory/私有历史）
        WispB->>WispA: 调用 resolve_relay(reply_direct) 同事务加锁校验 cited_note_ids 提交后回复（answered_direct）
        WispB-->>EmpB: 必须留下透明通知并写 owner_notified_at
        WispA-->>EmpA: 呈现回复结果并标注来源为员工 B 的共享笔记
    else 涉新请求、不确定信息、private/隔离原件或工期/审批/资源承诺
        WispB->>WispB: 严禁代答，将协同置为 pending_owner_review
        WispB->>EmpB: 小红点卡片及锁链根行抢占成功的唯一赢家单次轻声问讯（voice_reminded_at）
        EmpB-->>WispB: 员工 B 审核确认答复内容或拒绝/补充信息
        WispB->>WispA: 调用 resolve_relay(reply_after_confirm 或 close) 回复（answered_confirmed/closed）
        WispA-->>EmpA: 呈现经员工 B 确认的正式答复
    end
```

---

## 4. 平面 2 首版五表 MySQL 台账与解耦边界（预留给后置阶段）

阶段一平面 2 已定稿为 **MySQL 8.4 LTS** 与 `agent-core` 5 张框架表同库分前缀共存，业务侧首版固定 **5 张 `wisp_*` 表**（合计 **10 张表**；完整字段、DDL 与状态机详见 [wisp-mysql-schema.md](../data/wisp-mysql-schema.md)）；原始交互轨迹由 `agent-core` 的 `records` 表统一留痕，首版不单建 `wisp_tenants`、`wisp_raw_interactions` 或 `wisp_audit_logs`：

| MySQL 8.4 业务表 | 职责定位 | 主要写入主体 | 核心隔离与溯源键 | 关键状态 / 生命周期约束 |
| --- | --- | --- | --- | --- |
| `wisp_employees` | 单公司员工花名册、Wisp 树映射与语音免打扰开关 | 管理/同步流程与员工偏好 | `employee_id`、`auth_subject`、`wisp_tree_id` | `status`（`active \| inactive \| suspended`）、`voice_dnd` |
| `wisp_artifacts` | 上传原件元数据与隔离审批句柄（原件本体在平面 3） | 宿主上传登记与审批流程 | `employee_id`、`artifact_id` | 未定级/敏感件默认 Sealed Holding Area（`approval_status = 'pending'`）；支持 `withdrawn_at` |
| `wisp_work_notes` | 结构化个人工作笔记、方案 A 共享池与纠偏/撤回链 | `append_work_note`、`mark_correction_or_withdraw`、前端轻开关 | `employee_id`、`note_id`、`source_message_id`、`idempotency_key` | `visibility` 默认 `private`；支持 `supersedes_note_id` 纠偏、`withdrawn_at` 撤回与 `version` 乐观锁 |
| `wisp_relays` | 跨 Wisp 异步协同消息流水、提醒去重与待办闭环 | `send_wisp_message`、`resolve_relay`、语音提醒服务 | `correlation_id`、`from_employee_id`、`to_employee_id` | 5 态（`pending_owner_review \| waiting_reply \| answered_direct \| answered_confirmed \| closed`）；`cited_note_ids_json`、`owner_notified_at`、`voice_reminded_at`、`version` |
| `wisp_guidance_notes` | 分身小纸条与前台提示队列 | 预留未来冻结分身专属工具 `leave_guidance_note`；消费回写由宿主执行 | `guidance_id`、`employee_id` | `status`（`active \| consumed \| dismissed`）；`expires_at` 自动过滤、`consumed_at` 消费去重与 `version` 乐观锁 |

> **阶段边界声明：** 本文不设计任何后台本体建图多 Agent（史官/园丁/ROI 诊断）的内部逻辑、提示词、状态机或本体论写入工具。本体论建设当前延后；未来后置阶段仅允许通过只读 / 异步订阅方式消费上述 5 张业务表与 `records`（及经审批放行的平面 3 原件），并按 [企业本体论存储架构与数据契约](../data/ontology-storage.md) 写入平面 1（Neo4j）。

---

## 5. 非功能边界、审计要求与待确认事项

### 5.1 安全隔离、审计与延迟约束

- **单公司强隔离与防越权**：`wisp_work_notes`、`wisp_artifacts` 与 `recall_my_context` 必须严格校验服务端注入的 `employee_id = owner_employee_id`；`wisp_relays` 强制校验收发双方包含 `owner_employee_id`；`cited_note_ids` 门禁与跨员工越权须配套自动化测试。
- **留痕与私有审计留存**：原始对话由 `agent-core` `records` 表统一留痕；笔记纠偏/撤回、敏感件隔离状态与协同流转通过逻辑撤回（`withdrawn_at`）及时间戳保留，严禁物理抹除；模型纠错清理仅清除临时纠错上下文，不删除私有审计。
- **语音首字低延迟预算**：前台同步对话与语音回复路径严禁执行耗时批处理、全量文档解析或图数据库查询；复杂协同均经 `agent-core` 异步信箱解耦排队；`hy-memory` `on_turn_complete(run_evolve=True)` 须在轮后收尾阶段异步执行而不阻塞语音首字。

### 5.2 待确认事项

| 待确认项 | 当前状态 | 负责方 |
| --- | --- | --- |
| 平面 2 关系型治理库选型与首版 5 表 DDL 契约 | **已确认**：`MySQL 8.4 LTS` 与 `agent-core` 5 表共库（合计 10 表），首版 5 表见 [wisp-mysql-schema.md](../data/wisp-mysql-schema.md)（已沉淀 `wisp-deploy/mysql/init/002-wisp-schema.sql`） | 架构组 |
| `wisp_relays` 的 `max_hops` 默认值与语音主动提醒冷却窗 | **已确认初始默认值**：`WISP_MAX_HOPS=3`、`WISP_VOICE_COOLDOWN_SECONDS=5`（真实压测后再调优） | 产品/架构组 |
| 前台文字/语音 API、SSE 与 WebSocket 契约（与 `wisp-fe`、`presence` 对齐） | 待前后端联调确认 | 待指定 |
| 前台个人 Wisp 的 LLM 与 `hy-memory` LLM / Embedding 模型、向量维度与语音首字延迟指标 | 待模型/产品负责人确认 | 待指定 |
| `presence` 的 Library-First 集成契约、版本策略与实听字数回执字段（注：`agent-core[mysql,hy-memory]` 标准包依赖与唯一底层运行时已确认，不再列为待确认项） | 待架构负责人确认 | 待指定 |
| 后置阶段后台本体建图多 Agent 与本体论 `RegisteredTool` 插件 | 延后规划，本阶段不展开 | 待指定 |
