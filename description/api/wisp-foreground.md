# 前台个人 Wisp API

本文件描述 `灵犀（Wisp）后端服务`（`wisp-be`）阶段一前台个人 Wisp 的全部 HTTP、SSE 与 `presence` WebSocket 接口契约。业务接口统一挂载在 `API_PREFIX`（默认 `/artisan-engine/wisp/api`，无 `/dev` 前缀），健康探针另行保留根路径 `/health`。

## 接口目录

| 接口 | 方法 | 完整路径 |
| --- | --- | --- |
| [服务存活探针](#服务存活探针) | `GET` | `/health` 与 `/artisan-engine/wisp/api/health` |
| [发起对话 SSE 流](#发起对话-sse-流) | `POST` | `/artisan-engine/wisp/api/chat/stream` |
| [断点续传任务 SSE 流](#断点续传任务-sse-流) | `GET` | `/artisan-engine/wisp/api/chat/tasks/{task_id}/stream` |
| [读取本人任务树快照](#读取本人任务树快照) | `GET` | `/artisan-engine/wisp/api/chat/tree` |
| [查询个人工作笔记](#查询个人工作笔记) | `GET` | `/artisan-engine/wisp/api/work-notes` |
| [切换笔记可见性开关](#切换笔记可见性开关) | `PATCH` | `/artisan-engine/wisp/api/work-notes/{note_id}/visibility` |
| [纠偏工作笔记](#纠偏工作笔记) | `POST` | `/artisan-engine/wisp/api/work-notes/{note_id}/correct` |
| [撤回工作笔记](#撤回工作笔记) | `POST` | `/artisan-engine/wisp/api/work-notes/{note_id}/withdraw` |
| [上传原件至隔离暂存区](#上传原件至隔离暂存区) | `POST` | `/artisan-engine/wisp/api/artifacts/upload` |
| [查询本人原件列表](#查询本人原件列表) | `GET` | `/artisan-engine/wisp/api/artifacts` |
| [撤回本人原件](#撤回本人原件) | `POST` | `/artisan-engine/wisp/api/artifacts/{artifact_id}/withdraw` |
| [审批放行或拒绝原件](#审批放行或拒绝原件) | `POST` | `/artisan-engine/wisp/api/artifacts/{artifact_id}/approval` |
| [查询本人协同记录](#查询本人协同记录) | `GET` | `/artisan-engine/wisp/api/relays` |
| [主人确认后回复协同](#主人确认后回复协同) | `POST` | `/artisan-engine/wisp/api/relays/{relay_id}/confirm-reply` |
| [关闭协同记录](#关闭协同记录) | `POST` | `/artisan-engine/wisp/api/relays/{relay_id}/close` |
| [查询有效小纸条](#查询有效小纸条) | `GET` | `/artisan-engine/wisp/api/guidance-notes` |
| [忽略小纸条](#忽略小纸条) | `POST` | `/artisan-engine/wisp/api/guidance-notes/{guidance_id}/dismiss` |
| [签发语音 WebSocket 一次性票据](#签发语音-websocket-一次性票据) | `POST` | `/artisan-engine/wisp/api/voice/ticket` |
| [语音交互 WebSocket 桥接](#语音交互-websocket-桥接) | `WS` | `/artisan-engine/wisp/api/voice/ws` |

---

## 认证与统一错误约定

- **HS256 Bearer 认证**：除 `/health` 外，所有 HTTP 接口均要求请求头携带 `Authorization: Bearer <HS256_JWT>`（使用 `AUTH_SECRET_KEY` 恒定时间验签）；服务端从载荷 `sub` 映射 `wisp_employees.auth_subject` 解析可信 `owner_employee_id`，并校验 `status='active'`。**严禁信任客户端传入的 `employee_id` 或角色 Header 做授权**。
- **审批权限**：`POST /artifacts/{artifact_id}/approval` 额外要求当前员工 `auth_subject` 位于服务端配置的 `WISP_APPROVER_AUTH_SUBJECTS` 白名单内。
- **脱敏错误格式**：错误响应统一返回 `{"code": "...", "message": "..."}`，不回显原始 SQL、校验入参或异常堆栈。

| HTTP 状态码 | 典型业务错误码 | 说明 |
| --- | --- | --- |
| `400` | `policy_violation` / `direct_reply_restricted_only` | 违背业务状态机、方案 A 引用门禁或视图绑定规则 |
| `401` | `missing_token` / `invalid_token` / `token_expired` | 缺失或无效/过期令牌 |
| `403` | `employee_inactive` / `approver_required` | 账号未在职或无原件审批资格 |
| `404` | `note_not_found` / `artifact_not_found` / `relay_not_found` / `task_not_found` | 记录不存在或超出本人归属范围 |
| `409` | `note_version_conflict` / `note_idempotency_conflict` / `relay_version_conflict` | 乐观锁冲突或纠偏幂等键冲突（已脱敏） |
| `422` | `invalid_request` | 请求参数格式不合法（已脱敏） |
| `503` | `llm_not_configured` / `agent_runtime_closed` | 主对话模型尚未配置或运行时已关闭 |

---

## 服务存活探针

- **方法与完整路径**：`GET /health`、`GET /artisan-engine/wisp/api/health`
- **认证**：无需认证。
- **成功响应（`200 OK`）**：`{"status": "ok", "service": "wisp-be"}`。

---

## 发起对话 SSE 流

- **方法与完整路径**：`POST /artisan-engine/wisp/api/chat/stream`
- **认证与授权**：Bearer JWT；仅向当前可信主人专属 Wisp（`source="user"`）提交消息，启用 `InboxPolicy(max_interrupts=2, preview_max_chars=80)` 与轮后 `hy-memory` `on_turn_complete(run_evolve=True)`。
- **Body（`application/json`）**：

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `message` | `string` | 是 | 无 | 主人本轮输入文本（`1..8000`） |
| `channel` | `string` | 否 | `"text"` | `"text"` 或 `"voice"` |
| `artifact_ids` | `string[]` | 否 | `[]` | 已上传且归属本人的未撤回原件 UUID（最多 `20` 个） |
| `merge_with_previous` | `bool` | 否 | `false` | 是否允许与前序等待中的同源消息合并 |

- **成功响应**：`200 OK`，`text/event-stream`，按 `id: <sequence>\nevent: <type>\ndata: <json>\n\n` 输出公开事件（如 `task.started`、`message.delta`、`task.completed`）。

---

## 断点续传任务 SSE 流

- **方法与完整路径**：`GET /artisan-engine/wisp/api/chat/tasks/{task_id}/stream`
- **认证与授权**：Bearer JWT；仅允许读取本人发起的任务（他人或不存在返回 `404`）。
- **参数**：Query `after_sequence`（非负整数，默认 `0`）或 Header `Last-Event-ID`（取二者较大值）。
- **行为与边界**：若游标超出内存重放窗口，下发 `event: resync` 提示客户端改调 `GET /chat/tree`。

---

## 读取本人任务树快照

- **方法与完整路径**：`GET /artisan-engine/wisp/api/chat/tree`
- **认证与授权**：Bearer JWT；返回本人 `wisp_tree_id` 只读结构视图（`tree_id`、`head`、`active`、`workspace_retention`、`nodes`）。

---

## 查询个人工作笔记

- **方法与完整路径**：`GET /artisan-engine/wisp/api/work-notes`
- **参数**：可选 Query `visibility`（`private \| shareable`）、`category`、`q`、`limit`（`1..200`，默认 `50`）。
- **行为**：仅返回本人未撤回（`withdrawn_at IS NULL`）记录。

---

## 切换笔记可见性开关

- **方法与完整路径**：`PATCH /artisan-engine/wisp/api/work-notes/{note_id}/visibility`
- **Body**：`{"visibility": "private" | "shareable", "expected_version": 1}`。
- **行为**：乐观锁校验通过后递增 `version` 并返回最新笔记。

---

## 纠偏工作笔记

- **方法与完整路径**：`POST /artisan-engine/wisp/api/work-notes/{note_id}/correct`
- **Body**：`corrected_content`（必填）、`expected_version`（必填）、可选 `idempotency_key`、`visibility`、`category`、`tags`。
- **行为**：单事务逻辑撤回原记录并新建带 `supersedes_note_id` 的新记录；幂等键重复触发唯一约束时脱敏返回 `409 note_idempotency_conflict`。

---

## 撤回工作笔记

- **方法与完整路径**：`POST /artisan-engine/wisp/api/work-notes/{note_id}/withdraw`
- **Body**：`{"expected_version": 1}`。
- **行为**：逻辑撤回不物理删除；已撤回记录幂等返回 `no_change: true`。

---

## 上传原件至隔离暂存区

- **方法与完整路径**：`POST /artisan-engine/wisp/api/artifacts/upload`
- **媒体类型**：`multipart/form-data`，字段 `file`（必填）、`sensitivity_level`（可选，默认取 `WISP_DEFAULT_ARTIFACT_SENSITIVITY`）。
- **成功响应（`201 Created`）**：落盘 `DATA_DIR/artifacts/<employee_id>/` 并登记 `wisp_artifacts`（强制 `approval_status='pending'`），返回原件元数据、媒体 `attachment_type`（`images | audio | video | null`）与轻量 `supplemental_entry`。

---

## 查询本人原件列表

- **方法与完整路径**：`GET /artisan-engine/wisp/api/artifacts`
- **参数**：可选 Query `include_withdrawn`（默认 `false`）、`limit`（`1..200`，默认 `50`）。

---

## 撤回本人原件

- **方法与完整路径**：`POST /artisan-engine/wisp/api/artifacts/{artifact_id}/withdraw`
- **行为**：仅允许本人逻辑撤回（幂等返回 `no_change`）。

---

## 审批放行或拒绝原件

- **方法与完整路径**：`POST /artisan-engine/wisp/api/artifacts/{artifact_id}/approval`
- **认证与授权**：Bearer JWT 且当前账号必须命中服务端 `WISP_APPROVER_AUTH_SUBJECTS` 白名单（否则返回 `403 approver_required`）。
- **Body**：`{"owner_employee_id": "<目标员工ID>", "target_status": "approved" | "rejected"}`。

---

## 查询本人协同记录

- **方法与完整路径**：`GET /artisan-engine/wisp/api/relays`
- **参数**：可选 Query `status_filter`（`pending_owner_review | waiting_reply | answered_direct | answered_confirmed | closed`）、`direction`（`inbound | outbound | all`）、`limit`（`1..200`，默认 `50`）。
- **行为**：未传 `status_filter` 时默认排除 `closed`；显式传入 `status_filter=closed` 可查询本人已关闭记录。

---

## 主人确认后回复协同

- **方法与完整路径**：`POST /artisan-engine/wisp/api/relays/{relay_id}/confirm-reply`
- **Body**：`reply_summary`（必填）、`expected_version`（必填）、`cited_note_ids`（可选，非空时事务校验存在且归属本人）。
- **行为**：仅接收方主人对 `pending_owner_review` 记录可调用，提交后异步投递回执。

---

## 关闭协同记录

- **方法与完整路径**：`POST /artisan-engine/wisp/api/relays/{relay_id}/close`
- **Body**：`{"expected_version": 1}`。
- **行为**：收发参与方均可关闭；已处于 `closed` 时幂等返回 `no_change: true`。

---

## 查询有效小纸条

- **方法与完整路径**：`GET /artisan-engine/wisp/api/guidance-notes`
- **参数**：可选 Query `limit`（`1..50`）。仅返回本人 `status='active'` 且未过期的记录。

---

## 忽略小纸条

- **方法与完整路径**：`POST /artisan-engine/wisp/api/guidance-notes/{guidance_id}/dismiss`
- **Body**：`{"expected_version": 1}`。按乐观锁流转为 `dismissed`。

---

## 签发语音 WebSocket 一次性票据

- **方法与完整路径**：`POST /artisan-engine/wisp/api/voice/ticket`
- **认证与授权**：Bearer JWT（`Authorization: Bearer <HS256_JWT>`）；面向浏览器 WebSocket 握手签发短时单次有效票据（默认 `VOICE_WS_TICKET_TTL_SECONDS=30` 秒，服务端仅保存 SHA-256 摘要，消费即焚）。
- **成功响应（`200 OK`）**：`{"ticket": "<opaque>", "expires_in_seconds": 30, "ws_path": "/artisan-engine/wisp/api/voice/ws", "subprotocol": "wisp.v1"}`。

---

## 语音交互 WebSocket 桥接

- **方法与完整路径**：`WS /artisan-engine/wisp/api/voice/ws`
- **认证（严禁在 URL query 传长期凭据）**：
  - 服务端/非浏览器客户端：`Authorization: Bearer <HS256_JWT>`；
  - 浏览器客户端：先调用 `POST /artisan-engine/wisp/api/voice/ticket` 获取一次性票据，再经 `Sec-WebSocket-Protocol: wisp.v1, wisp-ticket.<ticket>` 发起握手；服务端校验并原子消费票据后**仅回显 `wisp.v1`**，绝不回显票据。
  - URL query `?token=...` 一律拒绝（关闭码 `4401`）。
- **宿主运行时与能力**：通过 `VOICE_ENABLED=true`、`VOICE_ASR_PROVIDER`、`VOICE_TTS_PROVIDER`、`VOICE_VAD_PROVIDER` 及密钥环境变量装配 `Presence`（默认关闭时不阻断 `/health`）；握手 `welcome` 时立即绑定会话并启动主动开口静默调度，冷却期或说话/播报结束后自动重查开关、`voice_dnd`、在线状态并经链根锁事务唯一抢占 `voice_reminded_at`；打断（Barge-in）按 `on_heard` 实听字数截断持久化历史。

---

## 宿主集成约束与待审原件守卫边界

- **待审原件防外泄守卫覆盖边界**：
  - 未审批放行（`approval_status='pending'` 或 `'rejected'`）原件守卫仅执行在有权访问本人原件的边界：**写入/纠偏/切换为 `visibility='shareable'` 的工作笔记入口**（`WorkNoteService`）、**主会话主动发起出站协同**（`send_wisp_message`）以及**主人明确确认后回复**（`resolve_relay(action='reply_after_confirm')`）；文本可读原件按 ID 与正文特征片段双重拦截，非文本/二进制原件按 ID 拦截。
  - **方案 A 受限自动直答视图（`evaluate_inbound_relay_restricted` / `reply_direct`）严禁读取任何附件列表、磁盘原件文件或其他传话**，仅读取当前协同请求与本人未撤回 `shareable` 笔记，并在 InnoDB 事务内通过 `ORDER BY note_id ASC FOR UPDATE` 复核引用有效性直至提交。
  - 独立评估运行时获取失败、`create` 失败或执行异常时，均按绑定 `relay_id` 精确回查并保守转交 `pending_owner_review`。
- **语音与配置一致性（与 `.env.example` 对齐）**：
  - `VOICE_ENABLED`（默认 `false`，保持 `/health` 非阻塞启动）、`VOICE_ASR_PROVIDER`、`VOICE_TTS_PROVIDER`、`VOICE_VAD_PROVIDER`（默认 `silero`）、`VOICE_ASR_API_KEY`、`VOICE_TTS_API_KEY`、`VOICE_ASR_MODEL`、`VOICE_TTS_MODEL`、`VOICE_VAD_MODEL_PATH`、`VOICE_MAX_CONCURRENT_SESSIONS`（默认 `20`）、`VOICE_WS_TICKET_TTL_SECONDS`（默认 `30`）；
  - 浏览器一次性 WS 票据存储当前为**单进程内存态（`WebSocketTicketStore`）**，适用于当前容器单 worker 部署约束；如后续横向多副本部署，须演进为共享存储。
  - 主动语音提醒在异步查询返回后、链根锁事务 `UPDATE` 前与打开播报消息前三重同步复核在线/说话/播报/冷却/开关状态，且同会话经 `_proactive_lock` 串行化防止双重调度。

---

## 关联文档

- [API 接口总览](readme.md)
- [前台个人 Wisp 系统架构与协同契约](../architecture/system/wisp-agent-architecture.md)
- [前台个人 Wisp 上下文、交互与工具精确契约](../architecture/system/wisp-context-and-interaction.md)
- [前台个人 Wisp MySQL 8.4 五表数据契约](../architecture/data/wisp-mysql-schema.md)
