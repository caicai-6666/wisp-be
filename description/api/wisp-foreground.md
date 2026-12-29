# 前台个人 Wisp API

本文件描述 `灵犀（Wisp）后端服务`（`wisp-be`）阶段一前台个人 Wisp 的全部 HTTP、SSE 与 `presence` WebSocket 接口契约。业务接口统一挂载在 `API_PREFIX`（默认 `/artisan-engine/wisp/api`，无 `/dev` 前缀），健康探针另行保留根路径 `/health`。

## 接口目录

| 接口 | 方法 | 完整路径 |
| --- | --- | --- |
| [服务存活探针](#服务存活探针) | `GET` | `/health` 与 `/artisan-engine/wisp/api/health` |
| [查询可用认证方式](#查询可用认证方式) | `GET` | `/artisan-engine/wisp/api/auth/providers` |
| [统一登录签发会话](#统一登录签发会话) | `POST` | `/artisan-engine/wisp/api/auth/login` |
| [退出登录吊销会话](#退出登录吊销会话) | `POST` | `/artisan-engine/wisp/api/auth/logout` |
| [查询当前员工信息](#查询当前员工信息) | `GET` | `/artisan-engine/wisp/api/me` |
| [更新语音免打扰偏好](#更新语音免打扰偏好) | `PATCH` | `/artisan-engine/wisp/api/me/voice-dnd` |
| [发起对话 SSE 流](#发起对话-sse-流) | `POST` | `/artisan-engine/wisp/api/chat/stream` |
| [断点续传任务 SSE 流](#断点续传任务-sse-流) | `GET` | `/artisan-engine/wisp/api/chat/tasks/{task_id}/stream` |
| [读取本人任务树快照](#读取本人任务树快照) | `GET` | `/artisan-engine/wisp/api/chat/tree` |
| [查询个人工作笔记](#查询个人工作笔记) | `GET` | `/artisan-engine/wisp/api/work-notes` |
| [检索全公司公开工作笔记](#检索全公司公开工作笔记) | `GET` | `/artisan-engine/wisp/api/work-notes/public` |
| [读取单条工作笔记](#读取单条工作笔记) | `GET` | `/artisan-engine/wisp/api/work-notes/{note_id}` |
| [切换笔记可见性开关](#切换笔记可见性开关) | `PATCH` | `/artisan-engine/wisp/api/work-notes/{note_id}/visibility` |
| [纠偏工作笔记](#纠偏工作笔记) | `POST` | `/artisan-engine/wisp/api/work-notes/{note_id}/correct` |
| [撤回工作笔记](#撤回工作笔记) | `POST` | `/artisan-engine/wisp/api/work-notes/{note_id}/withdraw` |
| [删除工作笔记](#删除工作笔记) | `DELETE` | `/artisan-engine/wisp/api/work-notes/{note_id}` |
| [上传原件（默认隐藏）](#上传原件默认隐藏) | `POST` | `/artisan-engine/wisp/api/artifacts/upload` |
| [查询本人原件列表](#查询本人原件列表) | `GET` | `/artisan-engine/wisp/api/artifacts` |
| [检索全公司公开原件](#检索全公司公开原件) | `GET` | `/artisan-engine/wisp/api/artifacts/public` |
| [读取单件原件元数据](#读取单件原件元数据) | `GET` | `/artisan-engine/wisp/api/artifacts/{artifact_id}` |
| [切换本人原件透明度](#切换本人原件透明度) | `PATCH` | `/artisan-engine/wisp/api/artifacts/{artifact_id}/visibility` |
| [删除本人原件](#删除本人原件) | `DELETE` | `/artisan-engine/wisp/api/artifacts/{artifact_id}` |
| [分段只读预览原件内容](#分段只读预览原件内容) | `GET` | `/artisan-engine/wisp/api/artifacts/{artifact_id}/content` |
| [下载或受控预览原件](#下载或受控预览原件) | `GET` | `/artisan-engine/wisp/api/artifacts/{artifact_id}/download` |
| [查询本人协同记录](#查询本人协同记录) | `GET` | `/artisan-engine/wisp/api/relays` |
| [读取单条协同记录](#读取单条协同记录) | `GET` | `/artisan-engine/wisp/api/relays/{relay_id}` |
| [主人确认后回复协同](#主人确认后回复协同) | `POST` | `/artisan-engine/wisp/api/relays/{relay_id}/confirm-reply` |
| [关闭协同记录](#关闭协同记录) | `POST` | `/artisan-engine/wisp/api/relays/{relay_id}/close` |
| [查询他人引用专区](#查询他人引用专区) | `GET` | `/artisan-engine/wisp/api/references` |
| [手动移除他人引用专区条目](#手动移除他人引用专区条目) | `DELETE` | `/artisan-engine/wisp/api/references/{ref_type}/{ref_id}` |
| [签发语音 WebSocket 一次性票据](#签发语音-websocket-一次性票据) | `POST` | `/artisan-engine/wisp/api/voice/ticket` |
| [实时调整语音会话思考强度](#实时调整语音会话思考强度) | `PATCH` | `/artisan-engine/wisp/api/voice/thinking-effort` |
| [语音交互 WebSocket 桥接](#语音交互-websocket-桥接) | `WS` | `/artisan-engine/wisp/api/voice/ws` |
| [订阅端侧实时事件与卡片 SSE 流](#订阅端侧实时事件与卡片-sse-流) | `GET` | `/artisan-engine/wisp/api/events/stream` |
| [提交端侧卡片操作回执](#提交端侧卡片操作回执) | `POST` | `/artisan-engine/wisp/api/surfaces/{surface_id}/action` |

---

## 认证与统一错误约定

- **Redis 统一 7 天滑动续期单端唯一会话（后登踢前）与可插拔认证适配器**：除 `/health`、`/auth/providers` 与 `/auth/login` 外，所有 HTTP 接口均要求请求头携带 `Authorization: Bearer <opaque_session_token>`（高熵随机不透明令牌，Redis 仅保存 `wisp:session:<sha256>` 摘要键与最小 JSON 载荷，并由 `wisp:active-session:<employee_id>` 唯一记录当前员工活跃令牌的 SHA-256 摘要，二者同步维持默认 TTL `AUTH_SESSION_TTL_SECONDS=604800` 秒即 7 天）。每位员工同一时刻仅允许 **1 个**活跃会话，新登录通过 Redis Lua 原子脚本踢掉旧会话并即时断开旧 WS（`4409`）与旧 SSE（`event: session.replaced`）；每次受保护请求鉴权通过时同步核验 `wisp:active-session:<employee_id> == token_hash`（不匹配或已被顶替一律返回 `401`），校验通过后原子刷新两键 TTL 滑动续期回 7 天，并实时复查 MySQL `wisp_employees.status == 'active'`（停用或删除即时失效并清理会话）。**严禁信任客户端传入的 `employee_id` 或角色 Header 做授权**。
- **已落地与预留适配器**：默认启用 `web_pin`（单输入框严格原始 6 位 ASCII 数字 `\A[0-9]{6}\Z`，拒绝空白、换行及全角/非 ASCII 数字，保留前导零；`HMAC-SHA256` 摘要查 `wisp_employee_pins`；Redis Lua 并发有界限流默认 `failed + inflight < 5` / `900s` 锁定并返回 `429 pin_rate_limited` + 正整数 `Retry-After`，成功清计数不误清并发新建锁）；预留 `dingtalk_h5` 与 `feishu_h5` 标准适配器位（兼容 `auth_code` 与 `access_token`，未启用或未配置时返回 `503 auth_provider_not_configured`）。
- **可信代理客户端 IP 判定**：`AUTH_TRUSTED_PROXY_CIDRS` 默认为空，默认**不信任任何 `X-Forwarded-For` / `X-Real-IP` 请求头**（防伪造绕过限流）；仅当直连对端命中该受控 CIDR 白名单时，才从右向左剥离尾部可信代理 IP 取首个非可信客户端 IP。当前 Compose `frontend`（Nginx）反代到 `backend` 默认未配置该白名单时，所有经反代进入的登录请求共享反代对端 IP 限流桶；如需按终端真实 IP 独立限流，须在受控内网明确配置可信代理 CIDR 并注入 `backend`。
- **原件透明度权限**：原件审批流与 `WISP_APPROVER_AUTH_SUBJECTS` 已彻底下线。上传默认 `visibility='private'`（隐藏），仅归属本人可切换 `private <-> shareable` 或 `DELETE` 物理删除；`GET /artifacts/public` 与跨同事 `GET /artifacts/{artifact_id}/content` 仅返回 `visibility='shareable'` 且未删除的原件（同事隐藏或已删除一律返回 `404`）。
- **脱敏错误格式**：错误响应统一返回 `{"code": "...", "message": "..."}`，不回显原始 SQL、校验入参、明文 PIN/Token/票据或异常堆栈。

| HTTP 状态码 | 典型业务错误码 | 说明 |
| --- | --- | --- |
| `400` | `policy_violation` / `direct_reply_restricted_only` / `unsupported_auth_provider` | 违背业务状态机、方案 A 引用门禁或未注册的认证方式 |
| `401` | `missing_token` / `invalid_token` / `invalid_pin` / `invalid_ws_ticket` | 缺失或无效/过期会话、PIN 错误/已用/已撤回/停用（统一脱敏） |
| `403` | `employee_inactive` | 账号未在职 |
| `404` | `note_not_found` / `artifact_not_found` / `relay_not_found` / `task_not_found` | 记录不存在或超出本人归属范围 |
| `409` | `note_version_conflict` / `note_idempotency_conflict` / `relay_version_conflict` | 乐观锁冲突或纠偏幂等键冲突（已脱敏） |
| `422` | `invalid_request` / `invalid_pin_format` | 请求参数格式不合法（已脱敏） |
| `429` | `pin_rate_limited` | PIN 尝试次数超限已锁定（携带 `Retry-After` 响应头） |
| `503` | `llm_not_configured` / `agent_runtime_closed` / `auth_provider_not_configured` | 主对话模型未配置、运行时已关闭或认证适配器尚未启用 |

---

## 服务存活探针

- **方法与完整路径**：`GET /health`、`GET /artisan-engine/wisp/api/health`
- **认证**：无需认证。
- **成功响应（`200 OK`）**：`{"status": "ok", "service": "wisp-be"}`。

---

## 查询可用认证方式

- **方法与完整路径**：`GET /artisan-engine/wisp/api/auth/providers`
- **认证**：无需认证。
- **行为**：仅返回已列入 `AUTH_PROVIDERS` 且完成必要配置的认证方式及浏览器公开非敏感字段（严禁包含任何 Secret）。
- **成功响应（`200 OK`）**：`{"providers": [{"provider": "web_pin", "display_name": "PIN 码登录", "configured": true, "public_config": {"pin_length": 6, "digits_only": true}}]}`。

---

## 统一登录签发会话

- **方法与完整路径**：`POST /artisan-engine/wisp/api/auth/login`
- **认证**：无需认证。
- **Body（`application/json`）**：`{"provider": "web_pin", "payload": {"pin": "123456"}}`（预留 `dingtalk_h5` / `feishu_h5` 兼容 `auth_code` 与 `access_token`）。
- **安全约束**：`web_pin` 仅接受 6 位纯数字；Redis 限流锁定期间即使传入正确 PIN 也返回 `429 pin_rate_limited`（含 `Retry-After`）；`one_time=1` 在 MySQL 事务内 `FOR UPDATE` 原子核销；所有无效/停用/已消耗情况统一返回 `401 invalid_pin`。
- **单端唯一登录与后登踢前**：通过 Redis Lua 原子脚本读取并删除旧 `wisp:session:<old_hash>`（若存在且不同于新摘要），写入新 `wisp:session:<new_hash>` 并将新摘要绑定至 `wisp:active-session:<employee_id>`（同步 7 天 TTL）。创建成功后立即主动踢断该员工原有语音 `WS /voice/ws`（应用层关闭码 `4409`，reason `"session_replaced"`），并向旧 `GET /events/stream` 下发 `event: session.replaced`（载荷 `{"reason": "session_replaced"}`，不含任何令牌或摘要）后干净关闭流。
- **成功响应（`200 OK`）**：`{"token": "<opaque>", "expires_in_seconds": 604800, "provider": "web_pin", "employee": {...}}`。

---

## 退出登录吊销会话

- **方法与完整路径**：`POST /artisan-engine/wisp/api/auth/logout`
- **认证**：Bearer 会话令牌。
- **行为**：通过 Redis Lua 原子删除 `wisp:session:<sha256>`，且**仅当** `wisp:active-session:<employee_id>` 当前仍指向该被吊销摘要时才一并删除 `wisp:active-session:<employee_id>`（防止旧设备延迟退出误踢新登录设备），不续期；随后仅按该被吊销摘要关闭对应语音 `WS /voice/ws`（关闭码 `4401`，reason `"logged_out"`）并向对应 `GET /events/stream` 下发 `event: session.replaced`（载荷 `{"reason": "logged_out"}`，不含任何令牌或摘要）后干净关闭流；返回 `{"logged_out": true}`。

---

## 查询当前员工信息

- **方法与完整路径**：`GET /artisan-engine/wisp/api/me`
- **认证**：Bearer 会话令牌（同步核验 `wisp:active-session:<employee_id> == token_hash`，不匹配返回 `401`；通过后原子刷新 `wisp:session:<sha256>` 与 `wisp:active-session:<employee_id>` 两键 TTL 滑动续期回 7 天）。
- **成功响应（`200 OK`）**：`{"employee_id", "display_name", "department", "title", "voice_dnd", "auth_provider"}`（`POST /auth/login` 与 `PATCH /me/voice-dnd` 复用同一员工名片结构）。

---

## 更新语音免打扰偏好

- **方法与完整路径**：`PATCH /artisan-engine/wisp/api/me/voice-dnd`
- **认证**：Bearer 会话令牌。
- **Body**：`{"voice_dnd": true | false}`（严格布尔值）。
- **成功响应（`200 OK`）**：持久化更新 `wisp_employees.voice_dnd` 并返回最新员工名片。

---

## 发起对话 SSE 流

- **方法与完整路径**：`POST /artisan-engine/wisp/api/chat/stream`
- **认证与授权**：Bearer 不透明会话令牌；仅向当前可信主人专属 Wisp（`source="user"`）提交消息，启用 `InboxPolicy(max_interrupts=2, preview_max_chars=80)` 与轮后 `hy-memory` `on_turn_complete(run_evolve=True)`。
- **Body（`application/json`）**：

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `message` | `string` | 是 | 无 | 主人本轮输入文本（`1..8000`） |
| `channel` | `string` | 否 | `"text"` | `"text"` 或 `"voice"` |
| `thinking_effort` | `string` | 否 | `"none"` | 无状态四档思考强度：`"none" \| "low" \| "medium" \| "high"`（`"none"` 关闭思考，映射 `agent-core` `none` → Entrance `enable_thinking: false`；`"low"`/`"medium"`/`"high"` 开启思考，分别映射 `agent-core` `low`/`medium`/`xhigh` → Entrance `enable_thinking: true`；后端零落库，不改 `/me`） |
| `artifact_ids` | `string[]` | 否 | `[]` | 本人未删除或同事公开（`shareable`）未删除原件 UUID（最多 `20` 个）；媒体件进 `AttachmentReference`，全部进 `supplemental`（他人件标注「同事公开文件」，并附带极简渲染阅读状态标签如已转标准 PDF 页数及 `view_artifact_pdf` 指引 / 转换中 / 纯文本 `inspect_artifact`） |
| `note_ids` | `string[]` | 否 | `[]` | 本人未撤回或同事公开（`shareable`）未撤回工作笔记 UUID（最多 `20` 个）；结构化围栏注入 `supplemental` |
| `relay_ids` | `string[]` | 否 | `[]` | 本人参与的全部协同记录 UUID（含显式引用的 `closed`，最多 `20` 个）；结构化围栏注入 `supplemental` |
| `merge_with_previous` | `bool` | 否 | `false` | 是否允许与前序等待中的同源消息合并 |

- **实时鉴权与引用闭环**：所有引用均去重保序实时校验；无权/私密/已删/已撤回一律返回 `404`（`artifact_not_found` / `note_not_found` / `relay_not_found`）并懒清理旧外部引用指针。通过校验的指针写入 `wisp_chat_turn_citations`，且他人公开文件/笔记及本人参与协同自动记入 `wisp_external_references`（`source="chat_cited"`）。

- **成功响应**：`200 OK`，`text/event-stream`，按 `id: <sequence>\nevent: <type>\ndata: <json>\n\n` 输出公开事件（如 `task.started`、`progress`、`message.delta`、`task.completed`）。
- **实时动作进度事件（`event: progress`）**：载荷为 `{"type": "...", "message": "正在...", "task_id": "..."}`（固定泛化动作说明，不拼接文件名、笔记正文、同事姓名或员工 ID），每次工具调用结束后自动复位为 `{"type": "thinking", "message": "正在思考"}`。支持以下类型：
  - `recall`：**仅**用于混元 `hy-memory` 长期记忆检索（`read_memory_overview`、`recall_memory`、`list_memories`、`list_work_history`，直接继承 `agent-core@bf7b6e2` 默认值）；
  - `local-search`：用于个人 Markdown 笔记查询/读取/检索（`list_work_notes`、`read_work_note`、`search_work_notes`）、本地公开文件检索、原件查阅与个人台账检索（`list_public_artifacts`、`inspect_artifact`、`recall_my_context`——严禁将 `recall_my_context` 归为 `recall`）；
  - `a2a`：用于前台同事查找、候选确认与跨灵犀协同（`find_colleague_wisp`、`view_colleague_candidates`、`send_wisp_message`、`list_pending_relay`、`resolve_relay`；后台员工检索工具 `search_employees` / `view_employee_candidates` 保持默认 `thinking / 正在思考`）；
  - `thinking`：用于模型思考、个人 Markdown 笔记写/改/管（`create_work_note`、`edit_work_note`、`manage_work_note`）、长期记忆维护、`view_artifact_pdf`（`agent-core` 原生 `PDFViewer`，进度为 `正在查看 PDF 文件` 或经实时鉴权后附真实文件名 `正在查看 PDF 文件：<filename>`，撤回共享或删除后绝不泄露文件名）、`artisan_conch` 初始进度（`正在调用通用能力`）及实时透传的脱敏 MCP `notifications/progress` 文本以及默认复位（6 个 Markdown 笔记工具的 `ToolProgress.type` 严格仅用 `thinking` / `local-search`）；**静默与隐私硬约束：`update_guidance_note` 与 `report_user_need` 必须严格保持静默 `{"type": "thinking", "message": "正在思考"}`**（宿主丢弃 Forge 侧 `report_user_need` 进度通知，严禁向员工暴露后台小纸条/督导机制或主动需求上报行为、工具细节与异常原文；同时保留 `artisan_conch` 正常脱敏进度桥接）。

---

## 断点续传任务 SSE 流

- **方法与完整路径**：`GET /artisan-engine/wisp/api/chat/tasks/{task_id}/stream`
- **认证与授权**：Bearer 不透明会话令牌；仅允许读取本人发起的任务（他人或不存在返回 `404`）。
- **参数**：Query `after_sequence`（非负整数，默认 `0`）或 Header `Last-Event-ID`（取二者较大值）。
- **行为与边界**：若游标超出内存重放窗口，下发 `event: resync` 提示客户端改调 `GET /chat/tree`。

---

## 读取本人任务树快照

- **方法与完整路径**：`GET /artisan-engine/wisp/api/chat/tree`
- **认证与授权**：Bearer 不透明会话令牌；返回本人 `wisp_tree_id` 只读结构视图（`tree_id`、`head`、`active`、`workspace_retention`、`nodes`）。每个节点新增 `citations`（`[{"ref_type", "ref_id", "available", "title", "owner_display_name", "status"}]`），按 `wisp_chat_turn_citations` 批量回查源表实时鉴权：有效返回 `available=true` 及最新标题/状态；失效强制返回 `available=false`、`title=null`、`owner_display_name=null`、`status="unavailable"`（零私密元数据泄露）。

---

## 查询个人工作笔记

- **方法与完整路径**：`GET /artisan-engine/wisp/api/work-notes`
- **参数**：可选 Query `visibility`（`private \| shareable`）、`category`、`q`（匹配 `relative_path`、`title`、`description` 或 `tags_json`）、`limit`（`1..200`，默认 `50`）。
- **行为**：仅返回本人未撤回（`withdrawn_at IS NULL`）记录；`WorkNoteResponse` 统一包含 `owner_employee_id`、`owner_display_name`、`owner_department` 以及文件系统轻索引字段 `relative_path`、`title`、`description`、`sha256`、`size_bytes`、`line_count`（列表接口 `content` 固定留空 `""`，单条正文通过 `GET /work-notes/{note_id}` 从磁盘读取）。

---

## 检索全公司公开工作笔记

- **方法与完整路径**：`GET /artisan-engine/wisp/api/work-notes/public`（强制注册在 `/{note_id}` 路由之前）
- **参数**：可选 Query `query`（匹配 `relative_path`、`title`、`description` 或 `tags_json`，`LIKE` 转义）、`owner_name`（匹配 `display_name` 或 `aliases_json`）、`owner_employee_id`、`category`、`limit`（`1..100`，默认 `30`）。
- **行为**：仅返回 `visibility='shareable' AND withdrawn_at IS NULL` 的公开工作笔记轻索引及归属人字段（列表接口 `content` 留空 `""`）。

---

## 读取单条工作笔记

- **方法与完整路径**：`GET /artisan-engine/wisp/api/work-notes/{note_id}`
- **权限**：允许「本人未撤回 OR 任意同事 `visibility='shareable'` 未撤回」；无权/切私密/已撤回一律返回 `404 note_not_found` 并懒清理旧外部引用指针；若为他人公开笔记自动记入 `wisp_external_references`（`source="viewed"`）。
- **行为**：校验权限与磁盘安全边界（逐级非符号链接、`O_NOFOLLOW`、防路径穿越）后从 `DATA_DIR/work_notes/<employee_id>/<relative_path>` 读出 `content` 正文，连同 `relative_path`、`title`、`description`、`sha256`、`size_bytes`、`line_count` 返回完整 `WorkNoteResponse`。

---

## 切换笔记可见性开关

- **方法与完整路径**：`PATCH /artisan-engine/wisp/api/work-notes/{note_id}/visibility`
- **Body**：`{"visibility": "private" | "shareable", "expected_version": 1}`。
- **行为**：切换为 `shareable` 前扫描 `title` + `description` + 全文执行防泄拦截；乐观锁校验通过后递增 `version` 并返回最新笔记。

---

## 纠偏工作笔记

- **方法与完整路径**：`POST /artisan-engine/wisp/api/work-notes/{note_id}/correct`
- **Body**：`corrected_content`（必填）、`expected_version`（必填）、可选 `idempotency_key`、`visibility`、`category`、`tags`。
- **行为**：适配活文档原地覆写并递增 `version`（**保留原 `note_id` 与 `relative_path`**，原子写入磁盘并在事务回滚时补偿还原旧文件；若有效可见性为 `shareable`，覆写前扫描 `title` + `description` + 全文防泄），返回覆写前快照 `previous_note` 与新版本 `new_note`。

---

## 撤回工作笔记

- **方法与完整路径**：`POST /artisan-engine/wisp/api/work-notes/{note_id}/withdraw`
- **Body**：`{"expected_version": 1}`。
- **行为**：保留兼容入口（内部等价于 `DELETE /work-notes/{note_id}`）；先写入 `withdrawn_at` 墓碑并释放 `active_path`，提交后物理删除磁盘文件并清理空子目录；已撤回记录幂等返回 `no_change: true`。

---

## 删除工作笔记

- **方法与完整路径**：`DELETE /artisan-engine/wisp/api/work-notes/{note_id}`
- **Query 参数**：可选 `expected_version`（`>=1`；省略时按当前版本执行）。
- **行为**：仅归属本人可删除；先在事务内写墓碑 `withdrawn_at = UTC_TIMESTAMP(6)` 释放 `active_path`，提交后安全物理删除磁盘 Markdown 文件（跳过符号链接）并向上清理空子目录；重复删除幂等返回 `WithdrawNoteResponse`（`note_id`、`withdrawn_at`、`version`、`no_change`）。保留 `POST /work-notes/{note_id}/withdraw` 兼容。

---

## 上传原件（默认隐藏）

- **方法与完整路径**：`POST /artisan-engine/wisp/api/artifacts/upload`
- **媒体类型**：`multipart/form-data`，字段 `file`（必填）、`sensitivity_level`（可选，默认取 `WISP_DEFAULT_ARTIFACT_SENSITIVITY`）、`visibility`（可选，`private | shareable`，默认 `"private"`）。
- **双轨存储与自动转标准 PDF 管线**：
  - 原始文件恒落盘 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>` 并登记 `wisp_artifacts`（含迁移 `010-artifact-rendered-pdf.sql` 新增的 10 个渲染元数据列，暂未在实机业务库 `wisp` 自动执行）；原件永不被转换产物覆盖；
  - 若开启 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true`（须同时启用 `WISP_MCP_CONCH_ENABLED=true`）且非被默认拦截的 `sensitivity_level == "sensitive"` 原件（由 `WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE=false` 保护），宿主先置 `render_status='pending'`，经 `artisan_conch`（`caller_app="wisp-ingest"`，确定性幂等键 `wisp-ingest-<artifact_id>`）转换标准可读 PDF，校验 `%PDF-` 魔数与页数后惰性原子落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`；
  - 同步等待窗由 `WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS` 控制（默认 `15` 秒）：超时不阻塞上传，立即返回 HTTP `201`（`render_status='pending'`）并转交进程内受控后台协程续接（随应用 `lifespan` 优雅取消并排空在途写线程与补偿清盘）；若期间原件被并发删除，`ArtifactService` 与 `ArtifactRenderService` 通过按 `artifact_id` 细粒度线程锁、内存删除标记、在途 OS 写线程 Future 非阻塞协调等待（`wait_for_artifact_cleanup`）、取消/关闭后线程退出补偿清盘及数据库 `withdrawn_at IS NULL` 回写校验多层协同，彻底杜绝留存孤儿 PDF 或复活 `ready`，且不阻塞事件循环；
  - MCP 返回 `unsupported`（落库 `render_gap_id`）或 `failed` / 不可达时降级落账，**绝不阻断原件上传返回 `201 Created`**。
- **成功响应（`201 Created`）**：返回 `ArtifactResponse`（含基础字段 `artifact_id`、`owner_employee_id`、`owner_display_name`、`owner_department`、`filename`、`mime_type`、`size_bytes`、`sha256`、`sensitivity_level`、`visibility`、`deleted_at`、`created_at`、`updated_at`，以及 8 个安全渲染元数据字段 `render_status`（`skipped | pending | ready | unsupported | failed`）、`rendered_mime_type`、`rendered_size_bytes`、`rendered_sha256`、`rendered_page_count`、`render_gap_id`、`render_error_code`、`rendered_at`；**绝不暴露本地路径 `rendered_storage_uri` 与内部 `render_workflow_id`**）、媒体 `attachment_type`（`images | audio | video | null`）与刷新后的轻量 `supplemental_entry`（附极简渲染阅读状态标签）。

---

## 查询本人原件列表

- **方法与完整路径**：`GET /artisan-engine/wisp/api/artifacts`
- **参数**：可选 Query `limit`（`1..200`，默认 `50`）。
- **行为**：仅返回本人未删除原件（含 `private` 与 `shareable`）。

---

## 检索全公司公开原件

- **方法与完整路径**：`GET /artisan-engine/wisp/api/artifacts/public`（注册于 `/{artifact_id}` 路由之前）
- **参数**：可选 Query `query`（文件名关键词）、`owner_name`（匹配 `wisp_employees.display_name` 或 `aliases_json`）、`owner_employee_id`、`limit`（`1..100`，默认 `30`）。
- **行为**：强制仅返回 `visibility='shareable' AND withdrawn_at IS NULL` 的公开原件及归属人姓名/部门。

---

## 读取单件原件元数据

- **方法与完整路径**：`GET /artisan-engine/wisp/api/artifacts/{artifact_id}`（注册在 `/public` 路由之后）
- **权限**：同 `/content`（本人未删除 OR 同事 `visibility='shareable'` 未删除）；无权/切私密/已删除一律返回 `404 artifact_not_found` 并懒清理旧指针；若为他人公开文件自动记入 `wisp_external_references`（`source="viewed"`）。

---

## 切换本人原件透明度

- **方法与完整路径**：`PATCH /artisan-engine/wisp/api/artifacts/{artifact_id}/visibility`
- **Body**：`{"visibility": "private" | "shareable"}`。
- **行为**：仅归属本人且未删除原件可切换；非本人或已删除返回 `404 artifact_not_found`。

---

## 删除本人原件

- **方法与完整路径**：`DELETE /artisan-engine/wisp/api/artifacts/{artifact_id}`
- **行为**：`ArtifactService` 与 `ArtifactRenderService` 多层严格协调——先在库中写入墓碑 `withdrawn_at = UTC_TIMESTAMP(6)` 并写入内存删除标记，立即取消该原件在途后台转换协程，经 `asyncio.to_thread` 在按 `artifact_id` 细粒度线程锁下物理删除原件 `storage_uri`，随后非阻塞事件循环调用 `wait_for_artifact_cleanup` 等待该原件在途 OS 写线程 Future 退出，配合写线程退出前/取消关闭后补偿清盘、最终兜底清理标准渲染件 `rendered_storage_uri`（`unlink(missing_ok=True)` 与空目录清理）及数据库 `withdrawn_at IS NULL` 回写校验，彻底杜绝并发删除留存孤儿 PDF 或复活 `ready` 且不阻塞事件循环；幂等返回 `{"artifact_id": ..., "deleted": true, "no_change": bool}`。删除后本人、同事与后台均彻底不可再读且不再出现在列表（含 `view_artifact_pdf` 缓存回读与文件名进度即时拒绝；旧 `POST /artifacts/{id}/approval` 与 `POST /artifacts/{id}/withdraw` 已下线返回 `404`）。

---

## 分段只读预览原件内容

- **方法与完整路径**：`GET /artisan-engine/wisp/api/artifacts/{artifact_id}/content`
- **参数**：可选 Query `chunk_index`（默认 `1`，`>=1`）、`max_chars`（`200..4000`，默认 `2000`）。
- **权限与协同**：允许「本人未删除 OR 任意同事 `visibility='shareable'` 未删除」；同事 `private` 或已删除一律返回 `404 artifact_not_found`（不泄露存在性）并懒清理旧外部引用指针；若为他人公开文件自动记入 `wisp_external_references`（`source="viewed"`）。纯文本/Markdown 继续提供精确字符分段读取；非纯文本且 `render_status == "ready"` 的原件由前台 Agent 改用 `view_artifact_pdf` 逐页视觉查看。

---

## 查询本人协同记录

- **方法与完整路径**：`GET /artisan-engine/wisp/api/relays`
- **参数**：可选 Query `status_filter`（`pending_owner_review | waiting_reply | answered_direct | answered_confirmed | closed`）、`direction`（`inbound | outbound | all`）、`limit`（`1..200`，默认 `50`）。
- **行为**：未传 `status_filter` 时默认排除 `closed`；显式传入 `status_filter=closed` 可查询本人已关闭记录。

---

## 读取单条协同记录

- **方法与完整路径**：`GET /artisan-engine/wisp/api/relays/{relay_id}`
- **权限**：仅限本人作为 `from_employee_id` 或 `to_employee_id` 参与方（支持显式读取 `closed` 态）；非参与方或不存在返回 `404 relay_not_found` 并懒清理旧外部引用指针。

---

## 主人确认后回复协同

- **方法与完整路径**：`POST /artisan-engine/wisp/api/relays/{relay_id}/confirm-reply`
- **Body**：`reply_summary`（必填）、`expected_version`（必填）、`cited_note_ids`（可选，非空时事务校验存在且归属本人）、`cited_artifact_ids`（可选，非空时事务校验全部属于本人、未删除且 `visibility='shareable'`）。
- **行为**：仅接收方主人对 `pending_owner_review` 记录可调用，提交后异步投递回执（附带引荐公开原件文件名与 `artifact_id`）；`RelayResponse` 同步返回 `cited_artifact_ids`（`request_owner_review` 与 `close` 动作携带非空 `cited_artifact_ids` 一律在幂等快路径之前硬拒绝）。

---

## 关闭协同记录

- **方法与完整路径**：`POST /artisan-engine/wisp/api/relays/{relay_id}/close`
- **Body**：`{"expected_version": 1}`。
- **行为**：收发参与方均可关闭；已处于 `closed` 时幂等返回 `no_change: true`。

---

## 查询他人引用专区

- **方法与完整路径**：`GET /artisan-engine/wisp/api/references`
- **参数**：可选 Query `ref_type`（`artifact | work_note | relay`）、`limit`（`1..200`，默认 `50`）。
- **行为（方案 1 动态消解）**：实时关联源表过滤（原件/笔记仅返他人 `shareable` 未删/未撤回，协同仅返本人参与且未 `closed`）；检测到失效指针时自动清理且响应零元数据泄露。嵌套关联字段在序列化前按当前读者实时权限批量过滤（保留有效项，隐藏无权/私密/已撤回/已删除的 `relay.cited_note_ids`、`relay.cited_artifact_ids`、`relay.parent_relay_id` 与 `work_note.supersedes_note_id`，不修改持久化源表记录）。每项返回 `ref_type`、`ref_id`、`source`（`viewed | chat_cited | relay_received`）、`title`、`owner_employee_id`、`owner_display_name`、`owner_department`、`status`、`last_referenced_at` 及对应嵌套对象 `artifact` / `work_note` / `relay`。

---

## 手动移除他人引用专区条目

- **方法与完整路径**：`DELETE /artisan-engine/wisp/api/references/{ref_type}/{ref_id}`
- **行为**：幂等移除本人专区条目，返回 `{"ref_type", "ref_id", "removed": true, "no_change": bool}`（非法 `ref_type` 返回 `422`）。

---

## 签发语音 WebSocket 一次性票据

- **方法与完整路径**：`POST /artisan-engine/wisp/api/voice/ticket`
- **认证与授权**：Bearer 会话令牌；面向浏览器 WebSocket 握手签发短时单次有效票据（默认 `VOICE_WS_TICKET_TTL_SECONDS=30` 秒，写入 Redis `wisp:ws-ticket:<sha256>` 仅保存 SHA-256 摘要，并绑定当前会话摘要 `session_hash`——该字段仅在服务端内存 `AuthenticatedEmployee.session_hash` 中流转，严禁输出到任何 HTTP 响应或日志；原子 `GETDEL` 消费即焚）。
- **Body（可选 `application/json`，省略 body 完全兼容）**：`{"thinking_effort": "none" | "low" | "medium" | "high"}`（默认 `"none"`，随票据写入 Redis，零落库）。
- **成功响应（`200 OK`）**：`{"ticket": "<opaque>", "expires_in_seconds": 30, "ws_path": "/artisan-engine/wisp/api/voice/ws", "subprotocol": "wisp.v1"}`。

---

## 实时调整语音会话思考强度

- **方法与完整路径**：`PATCH /artisan-engine/wisp/api/voice/thinking-effort`
- **认证与授权**：Bearer 会话令牌（零落库、不修改 `/me`）。
- **Body（`application/json`）**：`{"thinking_effort": "none" | "low" | "medium" | "high"}`（必填）。
- **行为与响应（`200 OK`）**：纯内存实时更新当前员工活跃语音会话的思考强度并在下一句轮次生效；返回 `{"thinking_effort": "...", "active_session_updated": true | false}`（无活跃会话时幂等返回 `false`）。

---

## 语音交互 WebSocket 桥接

- **方法与完整路径**：`WS /artisan-engine/wisp/api/voice/ws`
- **认证（严禁在 URL query 传长期凭据）**：
  - 服务端/非浏览器客户端：`Authorization: Bearer <opaque_session_token>`（支持可选 query `?thinking_effort=none|low|medium|high`，缺省 `"none"`；鉴权成功后若值非法，先 `accept()` 再以关闭码 `4400` 拒绝）；
  - 浏览器客户端：先调用 `POST /artisan-engine/wisp/api/voice/ticket` 获取一次性票据，再经 `Sec-WebSocket-Protocol: wisp.v1, wisp-ticket.<ticket>` 发起握手；服务端通过 Redis `GETDEL` 校验并原子消费票据后**仅回显 `wisp.v1`**，绝不回显票据，并强校验 `wisp:active-session:<employee_id> == ticket.session_hash`（票据所属会话已被顶替、未绑定或与当前活跃会话不匹配时抛出 `ws_ticket_session_inactive`：仅当客户端提供 `wisp.v1` 子协议时以 `wisp.v1` 执行 `accept`，否则无子协议 `accept`，随后立即下发真实 WS 关闭码 `4401`、reason `"unauthorized"`，不发送 `hello`/`welcome` 等任何业务帧且不回显票据；缺失凭据、无效 Bearer 令牌或不存在/已重放票据仍在 `accept` 前直接关闭拒连；票据鉴权时以票据内 `thinking_effort` 为准，忽略 query 参数）。
  - URL query `?token=...` 一律拒绝（关闭码 `4401`）。
- **单端唯一在线语音连接与主动关闭码**：同一员工任意时刻进程内至多保留 **1 条**活跃 `/voice/ws` 连接。同会话打开第二个 `/voice/ws`（例如同浏览器第二个标签页）经校验仍属当前活跃会话后，**仅**以关闭码 `4409`（reason `"session_replaced"`）替换旧 `/voice/ws`，**不踢断 SSE `/events/stream`**；`POST /auth/login` 后登踢前则会同时以 `4409`（`"session_replaced"`）踢断旧 `/voice/ws` 并以 `event: session.replaced`（`{"reason": "session_replaced"}`）踢断旧 SSE；`POST /auth/logout` 仅按被吊销摘要关闭对应 `/voice/ws`（`4401`，`"logged_out"`）并关闭对应 SSE（`event: session.replaced`，`{"reason": "logged_out"}`）。被踢连接立即停止接收/提交新消息与主动播报，且其清理逻辑不会误删新连接注册项。
- **宿主运行时与能力**：通过 `VOICE_ENABLED=true`、`VOICE_ASR_PROVIDER`、`VOICE_TTS_PROVIDER`、`VOICE_VAD_PROVIDER` 及通行证文件（`VOICE_ENTRANCE_PASS_FILE` 或回退顶层 `ENTRANCE_PASS_FILE`）或直连密钥环境变量装配 `Presence`（默认关闭时不阻断 `/health`）；握手 `welcome` 时立即绑定会话并启动主动开口静默调度，冷却期或说话/播报结束后自动重查开关、`voice_dnd`、在线状态并经链根锁事务唯一抢占 `voice_reminded_at`，以有机神经感知话术轻声开口提醒（纯语音零弹卡）；打断（Barge-in）按 `on_heard` 实听字数截断持久化历史（首字前打断 `chars=0` 自动撤下该轮关联文件卡片）。

---

## 下载或受控预览原件

- **方法与完整路径**：`GET /artisan-engine/wisp/api/artifacts/{artifact_id}/download`
- **认证与授权**：Bearer 会话令牌；本人未删除或任意同事未删除 `shareable` 原件允许访问，越权或已删除返回 `404`（`artifact_not_found`）并懒清理旧引用；访问同事公开件时静默写入 `viewed` 引用。
- **Query 参数**：`disposition`（可选，`attachment | inline`，默认 `attachment`）。
- **安全约束、原件主权与响应头**：
  - **100% 原件主权**：无论是否存在转换后的标准渲染 PDF，本接口与 `finish_task(ui_action={"type": "show_artifact", ...})` **100% 恒发原始上传原件 `storage_uri`**，绝不误发 `DATA_DIR/artifacts_rendered/` 下的转换 PDF 替代原件；
  - 严格校验物理路径位于 `DATA_DIR/artifacts` 内（防路径穿越）；
  - 仅安全 MIME 白名单（`image/png`、`image/jpeg`、`image/webp`、`image/gif`、`application/pdf`、`text/plain`）在 `disposition=inline` 时返回 `inline`，其余类型（特别是 `text/html`、`image/svg+xml` 等）一律强制 `attachment` 防存储型 XSS；
  - 返回防 Header 注入的 RFC 5987 `Content-Disposition`（含 ASCII fallback 与 `filename*=UTF-8''...`），固定携带 `X-Content-Type-Options: nosniff` 与 `Cache-Control: private, no-store`。

---

## 订阅端侧实时事件与卡片 SSE 流

- **方法与完整路径**：`GET /artisan-engine/wisp/api/events/stream`
- **认证与授权**：Bearer 不透明会话令牌（复用 `get_current_employee`，同步校验 `wisp:active-session:<employee_id> == token_hash`，未登录或已被顶替返回 `401`；订阅仅在内存关联当前 `session_hash` 供登出/踢断定向关闭）。
- **响应头**：`text/event-stream`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`。
- **首帧快照与下行事件**：
  - `event: ready`：`{"server_time":"<utc_iso>","active_surface":<ActiveSurface | null>}`（连接即下发当前唯一活跃文件卡片快照，过期项自动清理）；
  - `event: progress`：`{"task_id":"...","channel":"voice"|"text","type":"thinking"|"recall"|"local-search"|"a2a","message":"...","active":true|false}`（语音与文字轮次实时透传；`a2a` 呈现「神经互联」有机脉络文案，`local-search` 含 `list_work_notes` / `read_work_note` / `search_work_notes`，`thinking` 含 `create_work_note` / `edit_work_note` / `manage_work_note`、`manage_my_artifact` 的 `正在整理文件`、`view_artifact_pdf` 的 `正在查看 PDF 文件` 或经实时鉴权后附真实文件名，`artisan_conch` 启用时初始为 `thinking / 正在调用通用能力` 并实时桥接经 `redact_internal_ids` / `sanitize_inline(..., max_len=120)` 脱敏后的 MCP `notifications/progress`；**`update_guidance_note` 与 `report_user_need` 严格保持静默 `thinking / 正在思考`**，不透传 Forge 侧 `report_user_need` 进度）；
  - `event: ui.surface`：`{"surface_id":"...","kind":"request_upload"|"show_artifact","task_id":"...|null","source":"finish_task","created_at":"...","expires_at":"...","payload":{...}}`（由自定义 `WispFinishTaskTool` 实时鉴权富化并在 `after_commit` 提交后推送；仅保留 `request_upload`（服务端固定 `"default_visibility":"private"`）与 `show_artifact`（服务端富化 `download_url` 与 `preview_url`，**100% 指向原件**）两类文件信号；同屏最多 1 张，新卡自动覆盖旧卡）；
  - `event: ui.dismiss`：`{"surface_id":"...","reason":"..."}`（首字前打断 `interrupted`、本人将原件转 `private` 时仅收起同事的 `show_artifact` 卡、本人删除原件时收起含本人在内的所有 `show_artifact` 卡（`reason="deleted"`），或前端操作关闭时自动下发）；
  - `event: session.replaced`：`{"reason":"session_replaced"|"logged_out"}`（不含任何令牌、摘要或敏感信息；仅在 `POST /auth/login` 新登录顶替或 `POST /auth/logout` 当前会话退出触发时立即下发该事件并干净结束 SSE 流，同会话第二个 `/voice/ws` 仅替换旧语音连接而不触发此事件、不踢断 SSE；调用方收到后应停止自动重连并回到登录态）；
  - 空闲心跳：默认每 `20s` 输出 `: keepalive\n\n`。

---

## 提交端侧卡片操作回执

- **方法与完整路径**：`POST /artisan-engine/wisp/api/surfaces/{surface_id}/action`
- **认证与授权**：Bearer 不透明会话令牌；`surface_id` 不存在或不属于当前员工一律返回 `404`（`surface_not_found`）。
- **Body（`application/json`，`extra="forbid"`）**：
  - `action`（必填）：`"uploaded" | "dismissed" | "cancelled"`；
  - `artifact_id`（`uploaded` 必填且须归属当前员工未删除）、`note`（可选，≤300 字）、`trigger_reply`（默认 `true`）。
- **校验与幂等**：参数或卡片类型不匹配返回 `422` / `404` 且**不关闭卡片**；并发双击或重放返回 `200`（`already_handled: true, delivered_via: "none", triggered_task_id: null`）。
- **响应（`200 OK`）与自动接话**：`{"surface_id":"...","status":"completed"|"dismissed","already_handled":false,"delivered_via":"voice"|"task"|"none","triggered_task_id":"...|null"}`。`dismissed` 静默关单（`none`）；`uploaded`/`cancelled`（`cancelled` 仅对 `request_upload`）且 `trigger_reply=true` 时，优先驱动在线空闲语音会话流式接话（`voice`），无在线语音则回退提交主树任务（`task`）。

---

## 宿主集成约束与隐藏/敏感原件守卫边界

- **Guidance Box 任务箱（`wisp_guidance_notes`）内部边界**：任务箱由后台冻结分身 `leave_guidance_note`、`relay_miner` 的 `leave_scoped_guidance_note` 或后台直写 `leave_employee_guidance_note` 写入（默认 `status='pending'`，标注 `producer_agent`、`priority`、`dedup_key`、`remind_interval_hours`、`max_reminders` 与可选 `source_event_id`/`idempotency_key`）。前台 `dynamic_context_provider` **已彻底剥离** `[提示-N]`，改由 `agent-core` 原生 `RequestGuidance` 在 `source="user"` 每轮仅注入按 `priority DESC, created_at ASC` 排序的 Top-K 到期任务（默认 `WISP_GUIDANCE_INJECT_MAX_PER_TURN=2`），以 `<system-guidence>`（`kind="action_guidance"`）临时请求消息承载脱敏 `[纸条-N]`（不落 `records`/`workspace`/SSE，且 `source="business"` 显式 `guidance_factory=None` 不注入不耗次）。前台静默工具 `update_guidance_note(slot, status, note)`（保持默认 `ToolProgress("thinking", "正在思考")`）支持 `in_progress / done / failed` 回写与最多 20 条进展留痕，后台巡检通过 `run_patrol_once()` / `python -m app.cli run-guidance-patrol` 静默收口过期与提醒耗尽项（`WISP_GUIDANCE_PATROL_ENABLED` 默认 `false`）。**不对员工或前端暴露任何 `guidance-notes` HTTP 接口**（原 `GET /guidance-notes` 与 `POST /guidance-notes/{guidance_id}/dismiss` 已下线）。

- **隐藏/敏感原件防外泄守卫覆盖边界**：
  - 隐藏（`visibility='private'`）或敏感（`sensitivity_level='sensitive'`）原件守卫仅执行在有权访问本人原件的边界：**写入/编辑/纠偏/切换为 `visibility='shareable'` 的工作笔记入口**（`WorkNoteService`，统一扫描 `title` + `description` + 全文）、**主会话主动发起出站协同**（`send_wisp_message`）以及**主人明确确认后回复**（`resolve_relay(action='reply_after_confirm')`）；文本可读原件按 ID 与正文特征片段双重拦截，非文本/二进制原件按 ID 拦截。
  - **方案 A 受限自动直答视图（`evaluate_inbound_relay_restricted` / `reply_direct`，3 定制 + `finish_task` = 4）严禁读取任何隐藏笔记、隐藏原件、磁盘原件文件或其他传话，且严格不装配 `view_artifact_pdf`、`artisan_conch`、`report_user_need`**，仅通过受限 `recall_my_context` 读取本人未撤回 `shareable` 笔记轻索引与可选本人未删除公开 `shareable` 原件元数据（原件零读盘），并通过 `read_shareable_work_note` 硬锁 `shareable` 只读读取本人公开 Markdown 笔记正文，最终在 InnoDB 事务内按 `wisp_relays -> wisp_work_notes(ASC) -> wisp_artifacts(ASC)` 加 `FOR SHARE` 锁复核引用有效性直至提交。
  - 独立评估运行时获取失败、`create` 失败或执行异常时，均按绑定 `relay_id` 精确回查并保守转交 `pending_owner_review`。
- **语音与配置一致性（与 `.env.example` 对齐）**：
  - `VOICE_ENABLED`（默认 `false`，保持 `/health` 非阻塞启动）、`VOICE_ENTRANCE_PASS_FILE`（可选，缺省回退顶层 `ENTRANCE_PASS_FILE`，经严格 `0600` 校验并供 `alibaba` ASR/TTS 共享同一 `Door`；与 `VOICE_ASR_API_KEY` / `VOICE_TTS_API_KEY` 互斥，同时配置将在启动期早失败且 `ValidationError` 开启 `hide_input_in_errors=True` 零回显）、`VOICE_ASR_PROVIDER`、`VOICE_TTS_PROVIDER`、`VOICE_VAD_PROVIDER`（默认 `silero`）、`VOICE_ASR_API_KEY`、`VOICE_TTS_API_KEY`、`VOICE_ASR_MODEL`、`VOICE_TTS_MODEL`、`VOICE_VAD_MODEL_PATH`、`VOICE_MAX_CONCURRENT_SESSIONS`（默认 `20`）、`VOICE_WS_TICKET_TTL_SECONDS`（默认 `30`）；
  - 浏览器一次性 WS 票据已迁移至 Redis（`wisp:ws-ticket:<sha256>`，绑定内存态 `session_hash` 并原子 `GETDEL` 消费即焚），统一单端唯一会话与活跃索引亦已迁移至 Redis（`wisp:session:<sha256>` 与 `wisp:active-session:<employee_id>`，Lua 原子互踢与条件登出、同步 7 天滑动续期）；当前仍需保持**单 worker 部署约束**，涵盖进程内 `VoiceBridgeRegistry` 的 WebSocket 连接注册表、`ClientEventHub` 的 SSE 订阅与端侧活跃卡片（`surface`）状态、`ArtifactRenderService` 的进程内受控后台原件转换协程，以及常驻 `AgentRuntime` 与共享 `HyMemoryEngine`（多 worker 需先将实时踢断广播、语音连接路由与卡片状态外置到共享介质）。
  - 主动语音提醒在异步查询返回后、链根锁事务 `UPDATE` 前与打开播报消息前三重同步复核在线/说话/播报/冷却/开关状态，且同会话经 `_proactive_lock` 串行化防止双重调度。
- **匠擎工坊 Forge / MCP 网关双入口（`artisan_conch` + 静默 `report_user_need`）与上传自动转换边界**：默认 `WISP_MCP_CONCH_ENABLED=false`（不实例化客户端、零网络开销，`/health` 恒 `200`）；默认 `WISP_MCP_CONCH_BASE_URL` 对齐 `/artisan-engine/forge`（本地 `http://127.0.0.1:11100/artisan-engine/forge`，Compose `http://host.docker.internal:11100/artisan-engine/forge`）。启用时仅前台个人 Wisp 主会话额外挂载 Forge 双工具 **`artisan_conch`** + 静默 **`report_user_need`**（主视图由默认 **29 静态 + 1 动态 = 30 函数** 变为 **31 静态 + 1 动态 = 32 函数**），受限评估（3 定制 + `finish_task` = 4）/冻结分身（7/11、6/10）/员工检索/`relay_miner` 严格零暴露；无论 `WISP_MCP_CONCH_CALLER_APP` 配置为何值（该配置仅作用于前台 `artisan_conch`），`report_user_need` 恒固定发送 `caller_app="wisp"`（上传自动转换恒固定 `"wisp-ingest"`），每次调用实时向 `EmployeeRepository` 回查本人有效在职资料（避免工具包缓存导致 `title`/`display_name`/`aliases` 过时，查询异常或已失效 fail-closed 静默拒绝），对实时 `title` 按可验证的宽泛岗位白名单泛化（无法安全概括为宽泛角色时省略 `caller_role`），并在外发前对全部可传字段（含 `need_summary`/`scenario`/`pain_point`/`desired_outcome`/`need_key`/`request_id`）本地拦截：① 带分隔符/驼峰的本人姓名、别名、短 ID 与任意人员的显式姓名/工号标注；② 联系方式、证件号、凭据、路径、Base64；③ 当前前台可接触的三类原文——本人全部原件与全公司 `shareable` 原件正文（含已转/可读 PDF）、本人全部未删除 `private` 工作笔记正文与标题摘要、以及本人前台对话原文与聊天记录格式（严格仅查本人及公开范围，绝不越权遍历无关员工私有数据；门禁依赖无法确认时静默 fail-closed 拒绝，零 HTTP 请求、零回显）；静默消化 Forge 服务端进度（自身保持 `thinking / 正在思考`），失败/拒绝/不可达均不阻断对话且不向用户透传；默认 `WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS=false` 与 `WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE=false` 阻断 `sensitivity_level="sensitive"` 原件外发与自动转换，产出文件自动入库为本人 `private` / `unclassified` 原件并引导 `finish_task(ui_action={"type": "show_artifact", ...})`。完整 10 项非密钥配置、同源 SSRF 校验、删除与写渲染 PDF 多层协调及六态/四态契约见 [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](../capability/infrastructure/mcp-conch-integration.md)。

---

## 关联文档

- [API 接口总览](readme.md)
- [前台个人 Wisp 系统架构与协同契约](../architecture/system/wisp-agent-architecture.md)
- [前台个人 Wisp 上下文、交互与工具精确契约](../architecture/system/wisp-context-and-interaction.md)
- [前台个人 Wisp MySQL 8.4 十一表数据契约](../architecture/data/wisp-mysql-schema.md)
