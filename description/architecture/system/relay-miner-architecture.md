# 后台跨员工交互事件链挖掘 Agent 架构（`relay_miner`）

> **适用范围：** 本文档定义 `wisp-be/app/agent/relay_miner/` 的子包职责、Temporal 4 检查点持久化状态机、Step 0 → Step 1 → Step 2 业务规则、Stage 2 现场还原脱敏约束与运维 CLI 入口。本模块**零 Neo4j 写入**（`ontology_synced_version=0`），不触碰 [企业本体论存储架构与数据契约](../data/ontology-storage.md)。

---

## 1. 模块边界与唯一运行时约束

- **聚焦维度**：仅挖掘跨员工交互链（以 `wisp_relays` 为主信号），不处理单人工作笔记/个人习惯挖掘。
- **唯一底层运行时**：追溯子 Agent、结案核实 Agent、Stage 2 求证 Agent 与员工冻结分身**全部**基于 `agent-core` `AgentRuntime` + `RegisteredTool`（显式 `persist_new_nodes=False`、`InboxPolicy(enabled=False, max_interrupts=0)`、`PromptOptions(workspace=False)`、`auto_index_memory=False`，并共享同一 `AgentRuntime` 的 `RuntimeSettings(context_window_tokens=LLM_CONTEXT_WINDOW_TOKENS, generation=GenerationSettings(max_completion_tokens=LLM_MAX_COMPLETION_TOKENS))`，默认 `1000000`（1M）窗口与 `16000` 输出上限，约束 `LLM_CONTEXT_WINDOW_TOKENS > 8192`、`LLM_MAX_COMPLETION_TOKENS < LLM_CONTEXT_WINDOW_TOKENS`，`entrance` 下强校验 `1 <= LLM_MAX_COMPLETION_TOKENS <= 16000` 且单模型白名单仅放行 `deepseek-flash`），严禁自研工具循环。
- **沙箱隔离**：`contracts.py` 仅使用标准库 `dataclasses`；`app/agent/__init__.py` 与 `app/agent/relay_miner/__init__.py` 使用延迟 `__getattr__`；`workflow.py` 仅导入标准库、`temporalio` 与 `contracts.py`，严禁导入 `activities.py`、`runtime.py`、`app.config` 或执行 `Path.resolve()` / 文件 I/O 的宿主模块。
- **与基础设施底座衔接**：Temporal 开关、超时、脱敏探测与回放前提见 [Temporal 持久化工作流接入底座](../../capability/infrastructure/temporal-integration.md)。

---

## 2. 子包分层

```text
app/agent/relay_miner/
├── __init__.py       # 延迟导出服务、Workflow、Activities 与纯数据契约
├── contracts.py      # 纯标准库 dataclass 契约与 Activity 名称常量
├── prompts.py        # 追溯 / 结案核实 / Stage 2 求证 / 全局调度角色提示词
├── runtime.py        # RelayMinerService（4 组原子方法 + run_local 双模式复用）
├── workflow.py       # 确定性 RelayMiningWorkflow（4 检查点状态机）
├── activities.py     # 4 个幂等 Temporal Activity（Heartbeat）+ Schedule 注册
└── tool/
    ├── __init__.py
    ├── miner_tools.py   # 全局单步调度工具（4 个）
    ├── tracer_tools.py  # 向后追溯工具（4 个，硬受限于 S_frozen 与 cutoff_at）
    └── stage2_tools.py  # 冻结分身池、原件只读、防泄守卫、幂等小纸条与裁定工具
```

---

## 3. Temporal 4 检查点状态机

```mermaid
flowchart LR
    C1["检查点 1\nfreeze_snapshot\n锁定 S_frozen 与 staging_event_ids"] --> C2["检查点 2\nverify_staging_event\n无新动态跳过或问询根/叶分身"]
    C2 -->|非终态| C3["检查点 3\nsweep_or_extend_event\n1A 收尾归档 done / 1B 向下延长"]
    C3 -->|下一条遗留链| C2
    C3 -->|全部遗留链完毕| C4["检查点 4\nmine_next_new_event\n硬链折叠 + BFS + Stage 2 + 幂等建 open"]
    C4 -->|未清空且未达上限| C4
    C4 --> END["汇总 RelayMinerRunResult"]
```

- **重试与 Heartbeat**：所有 Activity 配置指数退避 `RetryPolicy`（`initial_interval=1s`、`backoff_coefficient=2.0`、`maximum_interval=2m`、`maximum_attempts=5`），业务校验/参数异常列入 `non_retryable_error_types`，并对所有抛往 Temporal 的异常统一脱敏为 `<ErrorType>: activity_failed` `ApplicationError`。长耗时 LLM Activity 设置 `start_to_close_timeout=15m`、`heartbeat_timeout=3m`，在每次模型交互、工具调用以及等待模型/冻结分身响应期间通过异步保活定时任务持续调用 `activity.heartbeat()`。
- **幂等防重保障**：
  - 新建事件：`creation_idempotency_key` 保留完整 `seed_relay_id`（超 128 字符自动哈希折叠防截断）；
  - 后台跟进小纸条：`idempotency_key` 保留完整 `event_id` 与 `slot_tag`（超 128 字符自动哈希折叠防截断）；
  - 归档/延长：依托 `wisp_event_items` 复合主键 `(event_id, relay_id)`、乐观锁、本轮 `claimed_by_run_id` 与 `step1_completed_run_id` 复核，确保 1A/1B「MySQL 已提交但回报 Temporal 前崩溃」重试零重复推理、零状态回退且零重复数据。
  - Step 2 计数与上限：Workflow 与 `run_local` 均将 `created_open`、`deduplicated_existing` 与 `dry_run_preview` 计入 `max_events_per_run`。
- **回放确定性**：Workflow 入口通过 `workflow.now().isoformat()` 一次锁定 `cutoff_at_iso` 确保重试不漂移；离线使用 `Replayer(workflows=[RelayMiningWorkflow]).replay_workflow(history, raise_on_replay_failure=True)` 验证；Workflow 历史仅存 ID、固定安全短结论码、计数与脱敏状态，不存原件正文、长对话或自由文本理由。

---

## 4. Day-1 业务规则（Step 0 → Step 1 → Step 2）

1. **Step 0 · 冻结集合 `S_frozen`**：通过键集分页全量有序锁定 `created_at <= cutoff_at - fresh_grace_minutes` 的未认领交互（默认 `fresh_grace_minutes=0`）与全部 `open`/`awaiting_closure` 暂存事件（无 1000/500 截断）；运行期新产生的交互留给下轮。
2. **Step 1 · 先遗留链核实再延伸**：
   - 活动探测与水位严格受 `cutoff_at` 截断（不偷看未来活动、不把水位推至未来）；冷却上限取 `min(next_check_after, last_checked_at + closure_check_cooldown_hours)`（缺 `next_check_after` 或缩短冷却均立即生效）；满足无新动态且未超冷却上限时跳过重复开分身（`skip_no_activity`）。
   - **分支 1A（已确认结束）**：必须在核实端与归档端同时验证**全部根/叶员工冻结分身已被真实成功问询**且根确认闭环、叶无未完阻塞（禁止无证据或仅叶伪报归档）；先从 `S_frozen` 收尾捞取大结局交互并要求 tracer 必须有效提交 `submit_trace_result`（未提交抛出可重试 `TracerIncompleteError`，绝不放行尾项进入 Step 2 变孤儿），按需补齐 Stage 2 后归档 `done`（写入 `closed_at`，准入未来 Stage 3 水位队列）。
   - **分支 1B（未结束 / 不知情）**：仅叶确认而根未确认必须保持 `open`；分身不知情转 `awaiting_closure` 并按需留小纸条；随后带着旧链从 `S_frozen` 向下延伸（未提交有效结果抛出 `TracerIncompleteError`；命中新交互时 `awaiting_closure` 自动回切 `open` 并重算 `leaf_employee_ids_json`）。
3. **Step 2 · 剥洋葱开新链**：按 `created_at` 取剩余队头 → 自动折叠同 `correlation_id` 硬链（计入节点预算，硬链节点 `>1` 时渲染骨架注入提示词）→ 向后追溯子 Agent 服务端有界 BFS（硬上限 `20` 节点 / `6` 跳，加锁防并行超额，提交必须经探查发现且受 `S_frozen` 校验；跨词断点可轻瞟同期工作笔记，已归属记录带 `[已归属 E-xx]` 支持合并）→ 按需执行 Stage 2 多轮冻结分身交叉求证与原件直读 → 幂等建档 `open`。
   - **显式因果 DAG（第 9 表 `wisp_event_edges`）与分支骨架注入**：事件链不再是扁平交互集合，而是由 `app/model/event_dag.py` 维护的显式因果有向无环图。`sweep` / `extend` 阶段通过 `render_event_dag_skeleton` 保底注入全部根节点、全部 **`[活跃分支末端]`**（`open_tip_relay_ids`，即无任何出边的节点）与最近节点；`submit_trace_result` 新增 `edge_attachments: list[RelayEdgeAttachment]` 并配备 R1 自定义 `parser` 与执行器失败撤销（二次非法提交立即清空前次暂存态，保留 BFS 探查记录供当轮修正重贴），且在提交期即对合并图（含 `extend` 模式的 `merge_target_event_id`）完成校验、非法合并直接返回 `correctable`；`sweep` 模式禁止填写 `merge_target_event_id`，`extend`/`sweep` 在 `matched_relay_ids=[]` 且无合并目标时拒绝孤立 `edge_attachments`；`extend` 合并走单事务 `merge_events(..., extra_items=...)`，杜绝先 `append_event` 后合并失败的脏写，且重试快路沿 `merged_into_event_id` 链按 `run_id` 恢复本轮合并认领集合并保留源事件溯源。第一层确定性硬贴优先生成 `explicit_parent_id`（精确反向必记 `reply_back`，非法方向不自动降级）与 `same_correlation` 边（兼容旧调用未传 `edges` 时合成 `legacy_backfill` 边）；冲突重复边拒绝、相同重复声明幂等，`link_basis='work_note_backed'` 仅限 `indirect_handoff`。第二层强制执行 6 条合理性硬门禁（唯一初始根且全图有向连通/禁断链倾倒与无桥合并、合法端点与禁自环、时间因果单调、人物衔接与 `indirect_handoff` 真实未撤回同期工作笔记 `evidence_note_id` 凭据强校验、Kahn 无环与真实拓扑深度 `hop_order`、`reason` 长度及笔记 `SealedTextGuard` / 参与员工隐藏（`private`）或敏感文本原件键集分页全量流式 `StreamingFileTextGuard` 拦截，原件缺失或不可读时 fail-closed 拒绝且不向追溯 Agent 暴露原件），并以 `open_tip_relay_ids` 的 `to_employee_id` 精确计算 `leaf_employee_ids`（同人双分支互不误消，回传后原分支退出末端、回传节点成新末端）。详见 [wisp-mysql-schema.md §3.8](../data/wisp-mysql-schema.md#38-wisp_event_edges-显式因果-dag-与-6-条合理性硬门禁)。
4. **矿工冻结分身隔离与 Stage 2 全字段脱敏**：矿工调用的冻结分身强制移除自主写入小纸条工具（统一走核实/Stage 2 受控工具以保证 `dry_run`、事件绑定与幂等键）、强制 `cutoff_at` 钳制交互/笔记/原件读取上界、并禁止分身直接读取隐藏（`private`）或敏感（`sensitive`）原件正文（原件直读仅走调查员受控工具并纳入守卫；已删除原件物理清除后彻底不可再读且不再出现在任何列表）；T-019 默认非矿工 `open_frozen_avatar` 契约不受影响。
   - **受控枚举与身份白名单**：`bottlenecks[*].category` 强制限定为共享受控枚举 `Stage2BottleneckCategory`（`passthrough \| waiting_reply \| handoff_gap \| approval_delay \| info_missing \| dependency \| dep \| process \| resource \| other`，保留 `"dep"` 兼容）；`participants[*].employee_id` 与非空 `bottlenecks[*].employee_id` 必须通过 `wisp_employees` 精确存在性白名单校验（`emp is not None and emp.employee_id == eid`）。`evidence_refs` 仅允许合法 UUID v4 的 `work_note_id` 或 `artifact_id` 及可选脱敏短注记（禁 `relay_id` 与原件正文）。
   - **短敏感原件拦截（`SealedTextGuard`）**：合并区间后重建特征（防尾块假阳性），先做 `NFKC` 归一化再移除空白转小写；整段 `2..11` 字短独立原件直接作为子串阻断、`1` 字原件按输出叶子归一化精确匹配阻断、`>=12` 字采用 12 字滑窗；多行原件中 `4..11` 字短行加入子串阻断、`>=12` 字按滑窗索引；同时拦截 8+ 高熵标识与 6–7 位含数字且含字母/连字符/下划线的高熵短码，保证任何非空白隐藏或敏感文本绝不产生空特征集。
   - **全字段递归守卫与最终持久化边界**：`exec_submit_stage2` 与 `RelayMinerService._persist_stage2_submission`（统一覆盖 Step 1A 归档前、Step 2 幂等补齐、Step 2 新建事件后全部 3 处 `update_stage2_result` 落库入口）均强制复核 `validate_stage2_findings`、真实员工白名单与 `collect_all_string_leaves({"summary": ..., "findings": ...})` 全字段递归脱敏（忽略字典键名以免 Schema 键误伤短原件）。`leave_scoped_guidance_note` 覆盖 `topic`、`guidance_text`、`source_summary` 与 `slot_tag`（并校验目标员工存在）；`submit_closure_verdict` 覆盖 `reason`。任意拦截失败均抛出固定不含原文的错误文案，保持 `submitted=False`、`stage2_status='pending'`、`stage2_findings_json='{}'` 与小纸条 0 写入。同一调查会话再次调用 `submit_stage2_findings`（或 `submit_closure_verdict`）时，参数准备阶段（`parser`）与执行器失败分支均立即撤销先前暂存态，确保最后一次调用被拒时绝不持久化旧版结论，而随后纠正为合规入参再次提交仍可正常落库。
   - **可复用员工检索双工具（Stage 2 增至 8 项工具）**：`build_stage2_investigator_tools` 在 `submit_stage2_findings` 之前新增 `search_employees`（参数 `description` + 可选 `result_id` + 可选 `include_inactive=False`）与 `view_employee_candidates`（仅读池），复用 `app/agent/employee_finder/` 双层候选集收窄与模块级不可变单例 `BACKSTAGE_EMPLOYEE_CACHE_POOL`（`scope="session"`）；透传 `relay_repo`、默认锚点、冻结边界 `cutoff_at` 与 `on_heartbeat` 保活心跳。在父 `result_id` 内精筛时严守单调子集（若父集 `include_inactive=False` 则不放宽），翻页实时回读 MySQL 并显式展示 `status`（离职/停用人员可核实 ID 但不可问询冻结分身）。内层 8 个原子工具均操作临时 `scope_id` 且语义各自区分：仅 4 个 `search_by_*`（`search_by_department`、`search_by_name`、`search_by_alias`、`search_by_title`）默认 `limit=None` 在允许集内保留全部匹配成员（文本预览仅前 10 人）；`list_recent_collaborators` 按近期度与频次返回（`limit` 默认 `20`，范围 `1..100`）并严守 `cutoff_at`；`list_departments` 统计当前范围内各部门人数；`combine_candidate_scopes` 对 `2~10` 个已有 `scope_id` 求交集或并集（严守 `⊆ initial_allowed_ids`）；`submit_employee_search` 校验并暂存最终候选集（传 `scope_id` 且 `ordered_employee_ids=[]` 整集提交全部成员，显式 `ordered_employee_ids` 保留 `200` 条上限，允许零命中空提交，带 R1 自定义 `parser` 与失败撤销）。外层 `>5` 人时仅返 `result_id` 并指引 `view_employee_candidates` 分页查看（详见 [wisp-agent-architecture.md §2.4](wisp-agent-architecture.md#24-可复用员工检索子-agent-双层架构与内外层工具清单appagentemployee_finder)）；预留 `extra_scope_tools` 供 Stage 3 Neo4j 图谱扩展，严禁弱化 `SealedTextGuard` 与 `validate_stage2_employee_ids`。
5. **全局调度 Agent 路径**：`RelayMinerService.run_with_global_agent(...)` 提供基于 `agent-core` `AgentRuntime` + `GLOBAL_MINER_ROLE_PROMPT` + 服务端权威状态机工具组的真实全局调度路径；工具反馈向模型完整呈现 `staging_event_ids` 与下一步操作，并在收口前校验禁止提前假成功。

---

## 5. 配置项（9 项非密钥参数）

配置定义位于 `app/config/relay_miner.py`（挂载至 `Settings.relay_miner`），同步维护在 `.env.example` 与 `wisp-deploy`：

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `RELAY_MINER_ENABLED` | `false` | 定时调度开关（`false` 时 Schedule 默认处于 paused） |
| `RELAY_MINER_INTERVAL_SECONDS` | `1800` | Schedule 触发间隔秒数（`30..86400`） |
| `RELAY_MINER_FRESH_GRACE_MINUTES` | `0` | 冻结宽限分钟数（`0..10080`） |
| `RELAY_MINER_LOOKAHEAD_HOURS` | `72` | 向后追溯时间窗小时数（`1..720`） |
| `RELAY_MINER_MAX_EVENTS_PER_RUN` | `10` | 单轮新建事件上限（`1..200`） |
| `RELAY_MINER_MAX_TRACE_NODES` | `20` | 单次追溯探索节点上限（`1..20`，服务端硬上限） |
| `RELAY_MINER_MAX_TRACE_DEPTH` | `6` | 单次追溯 BFS 跳数上限（`1..6`，服务端硬上限） |
| `RELAY_MINER_STAGE2_ENABLED` | `true` | 是否按需执行 Stage 2 现场还原 |
| `RELAY_MINER_CLOSURE_CHECK_COOLDOWN_HOURS` | `24` | 无新动态跳过核实的冷却上限小时数（`0..720`） |

---

## 6. CLI 与运维入口

- **手动触发挖掘**：
  - Temporal 模式（需 `TEMPORAL_ENABLED=true`）：`python -m app.cli run-relay-miner --wait`（支持 `--max-events`、`--grace-minutes`、`--lookahead-hours`、`--cooldown-hours`、`--stage1-only`、`--dry-run`）。
  - 离线/应急直跑：`python -m app.cli run-relay-miner --local --dry-run`。
- **常驻 Worker 与 Schedule**：
  - `python -m app.cli run-temporal-worker --ensure-schedule`：幂等创建/更新 `OverlapPolicy.SKIP` 的定时 Schedule，并监听 `TEMPORAL_TASK_QUEUE`（支持 `SIGINT`/`SIGTERM` 优雅排空退出）；
  - `python -m app.cli run-temporal-worker --schedule-only`：仅幂等注册/更新 Schedule 后退出。

---

## 7. 相关入口

- [项目说明](../../project.md) | [项目文档导航](../../readme.md) | [前台个人 Wisp 架构](wisp-agent-architecture.md) | [MySQL 九表数据契约](../data/wisp-mysql-schema.md) | [Temporal 持久化工作流接入底座](../../capability/infrastructure/temporal-integration.md)
