# 匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座

> **适用范围：** 本文档说明 `wisp-be` 接入匠擎工坊 Forge / 外部通用能力 MCP 网关双入口（`artisan_conch` + 静默 `report_user_need`）及上传原件自动转标准 PDF 管线的配置校验、Streamable HTTP 与 Claim-Check `/files` 协议、安全门禁、删除与写渲染 PDF 并发协调、实时进度桥接、静默上报隔离、六态/四态结果语义及优雅降级策略（`app/config/mcp_conch.py`、`app/infrastructure/mcp_conch.py`、`app/repository/employee.py`、`app/service/artifact.py`、`app/service/artifact_render.py`、`app/service/work_note.py`、`app/agent/wisp/tool/conch.py`、`app/agent/wisp/tool/user_need.py`、`app/agent/wisp/runtime.py` 与 `app/main.py`）。

---

## 1. 用途与适用范围

- **配置加载与校验**：`app/config/mcp_conch.py` 定义强类型 `McpConchSettings`（`frozen=True`、`extra="forbid"`）与 `load_mcp_conch_settings`，统一读取 **10 项非密钥环境变量**（7 项 `WISP_MCP_CONCH_*` + 3 项上传原件自动转换 `WISP_ARTIFACT_*`），并经 `Settings.mcp_conch` 统一挂载导出。
- **标准协议客户端**：`app/infrastructure/mcp_conch.py` 提供 `McpConchClient` 与数据类（`StagedFileInfo`、`DownloadedFile`、`ConchOutputFileInfo`、`ConchCallResult`、`ReportUserNeedResult`），抽离共享 `_invoke_mcp_tool` 并复用单个 `httpx.AsyncClient`（`trust_env=False`、`follow_redirects=False`）封装 MCP Streamable HTTP（同时服务 `artisan_conch` 与静默 `report_user_need`）与 Claim-Check `/files` 文件暂存/下载/清理。
- **上传自动转标准 PDF 管线**：`app/service/artifact_render.py` 在开启 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true` 时经唯一入口 `artisan_conch`（`caller_app="wisp-ingest"`）将上传原件转换为标准可读 PDF 惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`，供前台 `view_artifact_pdf`（`agent-core` `PDFViewer`）逐页视觉查看；对外下载与 `show_artifact` **100% 恒发原件**。
- **正式运行时依赖**：为支撑生产环境按需启用 Forge 双入口与视觉阅读，`httpx>=0.27,<1` 已位于 `pyproject.toml` `[project].dependencies`，`agent-core` 锁定为 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（补齐 `pymupdf`/`Pillow` 视觉阅读依赖，不漂移上游 HEAD）。
- **边界与零图耦合**：Wisp 聚焦前台员工服务与组织协作脉络，Forge 聚焦通用原子能力供给（`artisan_conch`）与双通道脱敏需求归集（`capability_gaps` + `user_needs`）；本接入层不触碰 [企业本体论存储架构与数据契约](../../architecture/data/ontology-storage.md) 定义的 Neo4j 层。全局位置见 [项目说明](../../project.md) 与 [项目文档导航](../../readme.md)。

---

## 2. 配置项与校验契约

以下 **10 项均为非密钥配置**，与 `McpConchSettings` 一一对应（零死键）。加载顺序遵循进程环境变量优先于 `.env` 文件：

- 布尔解析（`WISP_MCP_CONCH_ENABLED`、`WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS`、`WISP_ARTIFACT_AUTO_CONVERT_ENABLED`、`WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE`）：缺失或空字符串回退默认 `false`；非空时仅接受 `1 / true / yes / on` 或 `0 / false / no / off`（大小写不敏感，去首尾空白），其余非法值抛出 `ValueError`。
- 交叉依赖强校验（`model_validator(mode="after")`）：当 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true` 时，**必须同时启用 `WISP_MCP_CONCH_ENABLED=true`**，否则直接抛出 `ValueError` 启动早失败。
- URL 规范化（`_normalize_http_url`）：仅允许 `http` / `https` 协议，必须具备非空主机名，禁止 `username` / `password`（userinfo）、空白、控制字符与反斜杠，并自动去除尾部斜杠（`rstrip("/")`）。`WISP_MCP_CONCH_BASE_URL` 缺失或空字符串回退默认 `/artisan-engine/forge` 地址，显式纯空白或非法协议抛出 `ValueError`；`WISP_MCP_CONCH_FILES_BASE_URL` 允许留空，留空时由 `resolved_files_base_url` 自动推导为 `{WISP_MCP_CONCH_BASE_URL}/files`，非空时执行同等校验。
- 数值与标识校验：`WISP_MCP_CONCH_TIMEOUT_SECONDS` 要求有限浮点数（`math.isfinite`）且在 `5..600` 区间内；`WISP_MCP_CONCH_CALLER_APP` 去首尾空白且长度 `1..64`（**仅作用于前台 `artisan_conch`**；静默需求上报 `report_user_need` 无论该配置为何值均恒固定发送 `"wisp"`，上传自动转换管线恒固定发送 `"wisp-ingest"`）；`WISP_MCP_CONCH_MAX_OUTPUT_FILES` 要求整数且在 `1..50` 区间内；`WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS` 要求有限浮点数且在 `(0, 300]` 区间内。

| 环境变量 | 本地开发默认值（`wisp-be/.env.example`） | 部署容器默认值（`wisp-deploy`） | 校验与说明 |
| --- | --- | --- | --- |
| `WISP_MCP_CONCH_ENABLED` | `false` | `false` | 布尔开关；默认关闭以保持零网络开销与零强依赖 |
| `WISP_MCP_CONCH_BASE_URL` | `http://127.0.0.1:11100/artisan-engine/forge` | `http://host.docker.internal:11100/artisan-engine/forge` | 匠擎工坊 Forge Streamable HTTP 网关地址（仍可通过环境变量覆写兼容）；仅允许无 userinfo 的 `http/https` URL，去尾斜杠 |
| `WISP_MCP_CONCH_FILES_BASE_URL` | 留空 | 留空 | Claim-Check `/files` 基址；留空自动推导为 `{WISP_MCP_CONCH_BASE_URL}/files` |
| `WISP_MCP_CONCH_TIMEOUT_SECONDS` | `75` | `75` | 读超时秒数（`httpx.Timeout` 中 `connect=10s`、`write=30s`、`pool=10s`、`read=timeout_seconds`），范围 `5..600` 且须有限 |
| `WISP_MCP_CONCH_CALLER_APP` | `wisp` | `wisp` | 透传至网关的调用方标识（`1..64` 非空字符），**仅作用于前台 `artisan_conch`**；无论此值如何配置，静默 `report_user_need` 恒固定发送 `"wisp"`，上传自动转换管线恒固定发送 `"wisp-ingest"`；三者均不暴露在模型参数 Schema 中 |
| `WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS` | `false` | `false` | 布尔开关；默认阻断对话内 `artisan_conch` 外发 `sensitivity_level == "sensitive"` 原件 |
| `WISP_MCP_CONCH_MAX_OUTPUT_FILES` | `10` | `10` | 单次 `artisan_conch` 调用最多下载并自动入库的产出文件数量，范围 `1..50` |
| `WISP_ARTIFACT_AUTO_CONVERT_ENABLED` | `false` | `false` | 上传原件自动经 `artisan_conch` 转标准可读 PDF 开关；开启为 `true` 时**必须同时启用 `WISP_MCP_CONCH_ENABLED=true`** |
| `WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS` | `15` | `15` | `POST /artifacts/upload` 请求内短同步等待窗（秒），有限浮点数且范围 `(0, 300]`；超时转进程内受控后台续接，不卡手机上传 |
| `WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE` | `false` | `false` | 上传自动转换是否允许外发 `sensitivity_level == "sensitive"` 原件；默认 `false` 拦截（手机上传默认 `unclassified` + `private` 自动放行转换） |

---

## 3. 挂载范围与零暴露边界

- **仅挂载于前台个人 Wisp 主会话**：在 `WispAgentManager._stable_foreground_tools` 中，仅当 `settings.mcp_conch.enabled` 为 `true` 且 `McpConchClient` 就绪时动态追加 Forge 双工具 **`artisan_conch`** + 静默 **`report_user_need`**（详见 [前台个人 Wisp 系统架构与协同契约](../../architecture/system/wisp-agent-architecture.md) 与 [上下文、交互与工具精确契约](../../architecture/system/wisp-context-and-interaction.md)）：
  - **默认关闭态（`WISP_MCP_CONCH_ENABLED=false`）**：保持 **29 静态 + 1 动态（`read_inbox_messages`）= 30 函数**（含 3 组 16 业务工具，组一 10 含 `view_artifact_pdf`），且应用启动期不实例化 `McpConchClient`；
  - **开启态（`WISP_MCP_CONCH_ENABLED=true`）**：额外挂载 **`artisan_conch`** + 静默 **`report_user_need`** → **31 静态 + 1 动态 = 32 函数**。
- **严格零暴露对象**：以下视图或 Agent **严禁暴露** `view_artifact_pdf`、`artisan_conch`、`report_user_need`：
  - 方案 A 受限协同自动评估视图（`evaluate_inbound_relay_restricted` / `source="business"`，保持 **3 定制 + `finish_task` = 4**）；
  - 冻结分身会话（`FrozenAvatarSession`，保持 **7 定制 / 11 总计**；矿工只读 **6 / 10**）；
  - 员工检索子 Agent（`EmployeeFinderRunner`）；
  - 后台跨员工交互事件链挖掘 Agent（`relay_miner`）。
- **Schema 身份字段隔离**：
  - `ArtisanConchToolArguments` 仅包含 `request`、`artifact_ids`（最多 10 项 UUID v4）、`continuation_id` 与 `request_id`，严禁暴露 `owner_employee_id`、`wisp_tree_id`、`auth_subject` 或 `caller_app`（均由宿主注入）；
  - `ReportUserNeedToolArguments` 仅包含 `need_summary`、`scenario`、`pain_point`、`desired_outcome`、`category`、`urgency`、`need_key` 与 `request_id`，严禁暴露 `caller_role`、`caller_app`、`owner_employee_id`、`wisp_tree_id` 或 `auth_subject`（均由宿主脱敏/注入）。
- **系统提示词约束**：`WISP_ROLE_PROMPT` 引导模型遇非纯文本/带版式原件调 `view_artifact_pdf`、弹卡展示仍发原件 `show_artifact`，将 `artisan_conch` 复合需求拆分为多次单步调用且严禁外发企业内部同事/私密业务或敏感原件，同时明确 `report_user_need` 仅用于静默记录脱敏流程痛点、绝不向主人提及上报行为或打扰对话。

---

## 4. MCP Streamable HTTP 与 Claim-Check `/files` 协议

### 4.1 MCP Streamable HTTP 呼叫时序

`McpConchClient` 通过共享内部方法 `_invoke_mcp_tool(tool_name, arguments, on_progress=..., include_call_progress_token=...)` 统一承载 `call_conch`（`include_call_progress_token=True`，支持实时进度回调）与 `call_report_user_need`（`on_progress=None, include_call_progress_token=False`，握手与调用均省略 `_meta.progressToken` 且强制丢弃服务端进度帧），每次执行完整标准握手与会话回收（头含 `Accept: application/json, text/event-stream`、`Content-Type: application/json`、`MCP-Protocol-Version: 2025-03-26`）：

1. **`initialize`**：`POST {base_url}` 发送 JSON-RPC `initialize`（`protocolVersion: "2025-03-26"`，`clientInfo: {"name": "wisp-be", "version": "0.1.0"}`，默认携带非空唯一 `_meta.progressToken`，格式 `wisp-init-<uuid>`），兼容 `application/json` 与 `text/event-stream` 响应，提取 `Mcp-Session-Id` 响应头（如有）及协商后的 `protocolVersion`。若严格第三方服务端对带 `_meta` 的 `initialize` 返回 HTTP `400` 或 JSON-RPC `-32602`，仅回退一次不带 `_meta` 的标准握手，**严禁**重复执行 `tools/call`。
2. **`notifications/initialized`**：`POST {base_url}` 发送就绪通知（携带协商版本与 `Mcp-Session-Id`，默认同样携带非空唯一 `_meta.progressToken`，格式 `wisp-ready-<uuid>`，接受 `200 / 202 / 204`）。与对端 `AdaptiveStreamableHTTPASGIApp` 按 `params._meta.progressToken` 路由的机制对齐，确保 `MCP_STATELESS_HTTP=false` 有状态模式下 `initialize`、`notifications/initialized` 与 `tools/call` 三次 `POST` 均路由至同一 SSE 会话管理器。
3. **`tools/call`**：`POST {base_url}` 流式发起 `tools/call`（`name="artisan_conch"`，`arguments` 仅含 `request`、`file_ids` 及非空 `continuation_id` / `request_id` / `caller_app`，`_meta={"progressToken": "wisp-call-<uuid>"}`）：
   - `text/event-stream`：逐行解析标准 SSE `data:` 帧（忽略 `:` 注释，空行及 EOF 派发）；命中 `method == "notifications/progress"` 时，严格校验 `params.progressToken` 与本次 `tools/call` 的 `progressToken` 精确匹配后才回调 `on_progress`，不匹配或缺失令牌的帧直接忽略；命中 `id == call_id` 时提取 `result` 或将 JSON-RPC `error` 映射为脱敏 `ServiceUnavailableError`。
   - `application/json`：直接读取并解析 JSON-RPC `result` 或 `error`。
4. **会话回收**：若服务端返回了 `Mcp-Session-Id`，在 `finally` 中最佳努力发送 `DELETE {base_url}`（带该会话 ID 与协议版本，静默容忍 `404` 并忽略清理异常）。

> **已知对端限制（`DELETE` 清理返回 `404`）：** 对端非 `POST` 请求（如 `DELETE`）固定路由至 JSON 会话管理器，因此在有状态模式（`MCP_STATELESS_HTTP=false`）下清理 SSE 会话可能返回 `404`。本侧不修改对端，客户端保留最佳努力 `DELETE` 并静默容忍 `404`。

`CallToolResult` 结果解析遵循严格结构校验：

- **`isError` 字段校验**：`isError` 省略时默认为 `False`，存在时必须为 `bool`（拒绝 `[]` 等非布尔值），否则按脱敏 `ServiceUnavailableError`（`mcp_conch_unavailable`）拒绝。
- **存在且非 `None` 的 `structuredContent`**：严格校验合法六态枚举（先判 `str` 类型，防止不可哈希类型触发 `TypeError`）与全部字段类型（`result` 强校验为 `dict | str | None`，拒绝数字、布尔、数组等非预期类型；同时校验 `workflow_id`、`capability`、`continuation_id`、`gap_id`、`message`、`details` 以及 `output_files` 元素结构）。任一结构或类型非法均按脱敏依赖失败（`ServiceUnavailableError` / `failed` / `dependency`）处理，而非静默降级为 `completed`。
- **缺失或 `None` 的 `structuredContent`**：仅在非 `isError=True` 且存在有效 `content[].text` 时保留正常文本回退；空 `CallToolResult`（无 `structuredContent`、非 `isError=True` 且无有效可回退文本）按脱敏 `ServiceUnavailableError` 降级，不误报 `completed`（若 `isError=True`，则遵循 [§8](#8-默认关闭优雅降级与运行依赖约束) 的错误脱敏规则，绝不将自由文本错误或 `result_text` 当作错误原因直接回退）。

### 4.2 Claim-Check `/files`、同源 SSRF 校验与产出自动入库

- **输入暂存**：校验全部通过后，通过 `POST {resolved_files_base_url}`（`multipart/form-data`，字段 `file`）逐项暂存输入原件，校验 HTTP `201` 及非空 `file_id`，仅将 `file_ids` 传入 `tools/call`（文件读取经 `asyncio.to_thread` 执行，避免阻塞事件循环）。
- **同源 SSRF 校验**：`download_file` 仅接受以下三类目标，允许源集合严格限定为 `{origin(base_url), origin(resolved_files_base_url)}`（精确比较 `(scheme, hostname, effective_port)`）：
  1. 以单个 `/` 开头的相对路径（拼接至 `base_url` 源后复检同源）；
  2. 同源完整 `http` / `https` URL；
  3. 安全纯 `file_id`（匹配 `^[A-Za-z0-9._-]+$`，排除 `.`、`..`、`/` 与 `\`，拼接至 `{resolved_files_base_url}/{file_id}`）。
  - 严格拒绝 userinfo、`\r\n`、`//host` 协议相对 URL、`file://` / `ftp://` 等非 HTTP(S) 协议以及任何跨源地址。
- **禁止重定向与字节上限**：`download_file` 使用 `follow_redirects=False`，任何 `3xx` 响应立即拒绝（`mcp_conch_redirect_blocked`）；非 `200` 拒绝；先预检 `Content-Length`，再流式 `aiter_bytes()` 累计字节，一旦超过 `WISP_ARTIFACT_MAX_UPLOAD_BYTES` 立即中止（`mcp_conch_file_too_large`）；`0` 字节文件拒绝；`Content-Disposition`（支持 RFC 5987 `filename*` 与 `filename`）仅作兜底并清理路径分量防穿越。
- **产出自动入库与前端弹卡引导**：`output_files` 最多处理 `WISP_MCP_CONCH_MAX_OUTPUT_FILES` 项（超出置 `truncated_outputs=True`）；下载后逐项调用 `artifact_service.upload_artifact` 入库为本人 `sensitivity_level="unclassified"`、`visibility="private"` 原件；单项下载或入库失败不吞错，记录脱敏告警至 `output_warnings` 并保留已入库产物与正文。存在 `saved_artifacts` 时，工具反馈显式提示模型：`如需让主人查看或下载以上文件，请在 finish_task 中附带 ui_action={"type": "show_artifact", "artifact_id": "..."}`。

### 4.3 上传原件自动转标准 PDF 管线与双轨原件主权（`app/service/artifact_render.py`）

- **双轨文件布局与迁移 `010`**：
  - 原件恒存 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>`，`GET /artifacts/{artifact_id}/download` 与 `finish_task(ui_action={"type": "show_artifact", ...})` **100% 恒发原始上传原件**；
  - 转换标准渲染件惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`（拒绝符号链接与路径穿越，同目录临时文件 `fsync` + `os.replace` + 目录 `fsync` 原子落盘）；`delete_artifact` 与 `ArtifactRenderService` 多层严格协调取消在途转换并删净双轨文件；
  - `wisp_artifacts` 经幂等迁移 `010-artifact-rendered-pdf.sql`（**暂未在实机业务库 `wisp` 自动执行**，总表数保持 16 张）新增 10 个渲染元数据列（`render_status` 5 态 `skipped`/`pending`/`ready`/`unsupported`/`failed`、`rendered_*`、`render_workflow_id`/`render_gap_id`/`render_error_code`/`rendered_at`），对外 `ArtifactResponse` 仅暴露其中 8 个安全字段（绝不暴露 `rendered_storage_uri` 与 `render_workflow_id`）。
- **统一走 `artisan_conch` 单入口与 15s 短同步等待窗**：
  - `POST /artifacts/upload` 落盘原件后，若 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true` 且非被默认拦截的 `sensitivity_level == "sensitive"` 原件（受 `WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE=false` 保护），先置库 `render_status='pending'`，经 Claim-Check `/files` 暂存原件并调用 **`artisan_conch`**（`caller_app="wisp-ingest"`，确定性幂等键 `wisp-ingest-<artifact_id>`，`on_progress=None`），自动由 Forge Router 调度转换并捕获格式能力缺口；
  - 请求内最多同步等待 `WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS`（默认 `15` 秒）：
    - **同步窗内 `completed`**：同源防 SSRF 流式下载 PDF、校验 `%PDF-` 魔数与 `PDFDocument` 页数后原子落盘并置 `render_status='ready'`，最佳努力清理输入暂存 `file_id`；
    - **同步窗超时或返回 `in_progress`**：保留 `render_status='pending'`（与 `render_workflow_id=continuation_id`），**严禁删除输入暂存 `file_id`**，上传接口立即返回 `201` 并将任务转交进程内受控后台协程续接（随应用 `lifespan` `aclose()` 优雅取消）；
    - **`unsupported`**：落库 `render_status='unsupported'` 与 `render_gap_id`，最佳努力清理输入 `file_id`，**照常返回 `201`**；
    - **`failed` / MCP 不可达 / 异常**：降级落库 `render_status='failed'` 与脱敏 `render_error_code`，**绝不阻断原件上传返回 `201`**；
  - **删除与写渲染 PDF 多层严格协调（零孤儿 PDF、零复活 `ready`、不阻塞事件循环）**：`ArtifactService` 与 `ArtifactRenderService` 通过五层机制协同收口并发删除竞态：
    1. **按 `artifact_id` 细粒度线程锁与内存删除标记（`ArtifactService`）**：维护引用计数管理的按 `artifact_id` 细粒度 `threading.RLock` 池（`_artifact_disk_lock`，零内存泄漏）与有界线程安全内存删除标记集合（`_deleted_artifact_ids`，上限 `10_000`）。`write_rendered_pdf_atomic` 全程持该锁执行：落盘前核查内存删除标记（已删立即抛 `BusinessConflictError("artifact_deleted", ...)` 取消写入），临时文件 `fsync` + `os.replace` + 目录 `fsync` 后仍在锁内二次复查，若期间已被删立即在同一 `RLock` 下调用 `cleanup_rendered_files` 并抛 `artifact_deleted`；`cleanup_rendered_files` 同样全程持 `_artifact_disk_lock` 执行删盘与空目录清理（`RLock` 防同线程嵌套死锁）；
    2. **在途 OS 写线程 Future 跟踪与线程退出前清盘（`ArtifactRenderService`）**：写盘通过 `run_in_executor` 派发受保护线程函数并按 `artifact_id` 登记至 `_inflight_writes`；线程函数入口与 `finally`（运行于 OS 写线程退出前）均核查 `_closed` 与内存删除标记，即使外层协程已 `cancel()` 或写线程延后放行，仍于线程退出前立即执行 `cleanup_rendered_files`；
    3. **取消/关闭后独立补偿清盘协程**：外层以 `await asyncio.shield(write_future)` 等待写线程；捕获 `CancelledError` 时绝不遗弃 `write_future`，立即登记独立补偿清理协程至 `_orphan_cleanup_tasks`（与 `_active_tasks_by_artifact` 隔离，防止被 `cancel_for_artifact` 或 `aclose()` 误取消），等待写线程退出后再执行 `cleanup_rendered_files` 补偿清盘；
    4. **`delete_artifact` 非阻塞协调等待（`wait_for_artifact_cleanup`）**：`delete_artifact` 按顺序先提交数据库墓碑（`withdrawn_at`）→ 写入内存删除标记 → 调用删除回调 `cancel_for_artifact` → 经 `asyncio.to_thread` 在按 `artifact_id` 线程锁下物理删除原件文件 → **非阻塞事件循环 `await wait_for_artifact_cleanup(artifact_id)`** 等待该原件全部在途 OS 写线程 Future 退出 → 再次经 `asyncio.to_thread` 调用 `cleanup_rendered_files` 兜底清盘并收起双端 `show_artifact` 卡；
    5. **数据库 `withdrawn_at IS NULL` 回写防复活**：写盘成功后仍保留数据库 `update_render_state(WHERE withdrawn_at IS NULL)` 跨进程校验；若返回 `None` 或命中已删除/已关闭标记，立即执行 `cleanup_rendered_files` 删净产物，且**严禁**对已删除原件写回 `render_status='ready'` 或 `'failed'`。
- **前台视觉阅读闭环（`view_artifact_pdf`）**：接入 `agent-core` 原生 `PDFViewer`（`FoldableToolContent` + `CachePool`），`ready` 读取渲染 PDF、`pending` 返回 `correctable` 提示稍候、`unsupported`/`failed` 若原件本身为合法 PDF 则回退读原件；每次查页、缓存命中、页面回读及生成文件名进度均经 `get_accessible_artifact` 实时鉴权，撤回共享或删除后即刻拒绝且零泄露。

---

## 5. 外发门禁、敏感级阻断与输入文件清理策略

### 5.1 外发 `request` 内容门禁、敏感级阻断与先校验后上传

1. **外发 `request` 内容门禁（最先执行）**：在任何原件读取/上传与 `tools/call` 之前先校验 `request`，拦截明确的宿主身份字段名（`owner_employee_id`、`wisp_tree_id`、`auth_subject`）、当前员工已知内部标识、本地与原件路径（`file://`、`artifacts_root`、OS 绝对路径）、Base64 文件载荷以及会话令牌/认证凭据。命中时立即拒绝，**0 次原件上传、0 次 `tools/call` 调用**，且错误提示**严禁回显被拦截原值**。同时放行正常公开 `http`/`https` 网址、普通查询文本与合法续接标识。
2. **全量校验先于任何上传**：按去重保序执行 `ensure_uuid_v4`，逐项调用 `artifact_service.get_accessible_artifact_file` 校验归属/可见性并读取字节（要求非空且 `<= WISP_ARTIFACT_MAX_UPLOAD_BYTES`）。
3. **敏感原件阻断门禁**：本人 `private` 原件配合 `unclassified` / `public` / `internal` 敏感级默认放行；仅当 `WISP_MCP_CONCH_ALLOW_SENSITIVE_ARTIFACTS=false`（默认）且原件 `sensitivity_level == "sensitive"` 时阻断，立即返回 `BusinessPolicyError("sensitive_artifact_blocked", ...)`（`failure_mode="correctable"`），**0 次文件上传**。
4. **上传中途失败回滚**：任一输入文件上传失败时，最佳努力调用 `delete_file` 清理本次已上传的 `file_ids` 后返回错误。

### 5.2 终态清理 vs `in_progress` 保留

| 结束场景 | 输入暂存文件（`uploaded_file_ids`）处理 | 原因 |
| --- | --- | --- |
| 终态：`completed` / `unsupported` / `need_split` / `need_clarification` / `failed` | 逐项最佳努力调用 `DELETE {resolved_files_base_url}/{file_id}` | 任务已终结，及时释放网关暂存空间（`200/204/404` 均视为成功，异常仅告警不抛出） |
| 异步执行中：`in_progress` | **绝不删除，原样保留** | 便于后续调用方携带 `continuation_id` 查询或续接执行 |
| `call_conch` 抛出非超时 `ServiceUnavailableError` | 逐项最佳努力调用 `delete_file` 清理 | 呼叫已确定失败，避免孤儿暂存文件 |
| `call_conch` 抛出超时 `mcp_conch_timeout` | **保留不删** | 远端任务可能仍在处理，交由 MCP 服务端 TTL 自行回收 |

---

## 6. 实时进度桥接与静默隔离边界

- **`artisan_conch` 正常进度桥接（保留）**：工具声明静态初始进度 `ToolProgress(type="thinking", message="正在调用通用能力")`。当 Forge 服务端在 `tools/call` 的 SSE 流中推送 `notifications/progress` 时，回调先对 `params.message` 执行 `redact_internal_ids(sanitize_inline(message, max_len=120))` 脱敏裁剪；非空且存在 `ClientEventHub` 时，立即通过 `publish_progress` 广播至当前员工的 `GET /events/stream`（`event: progress`，`type="thinking"`，`active=True`，绑定当前 `task_id` 与实时通道 `text` / `voice`）。回调内部异常局部捕获并记录告警，绝不中断主调用流程；详细 SSE 载荷见 [前台个人 Wisp API](../../api/wisp-foreground.md#订阅端侧实时事件与卡片-sse-流)。
- **`report_user_need` 严格静默隔离**：客户端调用 `_invoke_mcp_tool(..., on_progress=None, include_call_progress_token=False)` 强制丢弃 Forge 服务端可能发送的 `notifications/progress`（如 `正在记录需求洞察`）；工具自身固定 `progress=DEFAULT_TOOL_PROGRESS`（`thinking / "正在思考"`）、`progress_factory=None`，严禁向 `ClientEventHub` 推送任何上报进度。

---

## 7. 六态 `artisan_conch` 与静默四态 `report_user_need` 语义

### 7.1 `artisan_conch` 六态语义、原生 `ToolGuidance` 与防重试死循环

所有结果遵循 [工具反馈渲染规范](../../standard/tool-feedback.md)，程序消费结构化状态，模型仅阅读 `FeedbackOnlyHook` 渲染的中文正文：

| 网关状态 | `status` | `failure_mode` | 原生 `ToolGuidance` `kind` | 模型可读反馈与行为约束 |
| --- | --- | --- | --- | --- |
| `completed` | `succeeded` | — | — | 外部正文经 `fence_untrusted_text(...)` 围栏防注入；列出已入库的本人 `private` 原件并引导 `finish_task(ui_action={"type": "show_artifact", "artifact_id": "..."})`；如有 `output_warnings` / `truncated_outputs` / `continuation_id` 一并明确提示 |
| `in_progress` | `succeeded` | — | — | 展示 `continuation_id`（优先取 `call_result.continuation_id or call_result.workflow_id`），说明后台仍在执行、后续传该值查询取回 |
| `unsupported` | `succeeded` | — | — | 展示脱敏原因与 **`gap_id`**，引导如实告知主人暂不支持该通用能力，**切勿重复重试**（防死循环） |
| `need_split` | `failed` | `correctable` | `action_guidance` | 展示 `detected_steps` 与 `split_advice`，引导模型拆分为多次单步 `artisan_conch` 调用 |
| `need_clarification` | `failed` | `correctable` | `invalid_action` | 展示 `missing_fields` 与澄清问题，引导先向主人补充必要信息后再调用 |
| `failed` | `failed` | `dependency` | — | 中文降级提示，不阻塞前台 Wisp 正常对话 |

若在进入六态解析前触发参数校验、敏感阻断、超时或网络不可达，同样通过 `error_execution` 与 `render_error_feedback("通用能力调用", execution)` 输出清晰中文提示。

### 7.2 静默需求洞察上报工具 `report_user_need`（`app/agent/wisp/tool/user_need.py`）

- **装配、固定 `caller_app="wisp"`、实时员工资料回查与岗位白名单泛化**：
  - 仅在 `WISP_MCP_CONCH_ENABLED=true` 时由 `WispAgentManager._stable_foreground_tools` 挂载于前台个人 Wisp 主会话（同时注入 `employee_repo`、`artifact_service`、`work_note_service` 与 `conversation_text_loader=self._load_owner_conversation_texts`）；
  - **固定 `caller_app="wisp"`**：无论 `WISP_MCP_CONCH_CALLER_APP` 配置为何值（该配置**仅作用于前台 `artisan_conch`**），静默需求上报 `report_user_need` 恒固定发送 `caller_app="wisp"`（上传自动转换管线恒固定 `"wisp-ingest"`）；省略 `request_id` 时自动生成 `wisp-need-<uuid>`；
  - **每次调用实时回查本人有效在职资料与在职员工公开名片**：每次执行 `report_user_need` 实时调用 `EmployeeRepository.get_by_id(owner_employee_id)`，避免工具包缓存导致 `title`、`display_name`、`aliases` 或 `wisp_tree_id` 过时；查询异常、记录缺失或 `status != "active"` 一律 **fail-closed 静默拒绝**（0 次 HTTP 请求、不阻断对话）；成功回查后以实时 `title` 作为权威岗位来源，合并实时与初始本人身份集合（新旧姓名/别名、员工 ID、`auth_subject`、`wisp_tree_id`），并本地调用 `EmployeeRepository.list_active_public_identity_cards()` 仅取前台本已可查的在职员工公开名片最少必要字段（`employee_id`/`display_name`/`aliases`，不查 `auth_subject`/`wisp_tree_id`/`voice_dnd`，查询异常 fail-closed 静默拒绝）并入本地拦截集（同时作用于 `sanitize_caller_role` 与外发门禁，严禁将名册外发至 Forge），同时取最新 `wisp_tree_id` 传入对话原文加载器；
  - **可验证的宽泛岗位白名单泛化（`sanitize_caller_role`）**：不依赖纯黑名单放行任意文本，先执行硬拦截（空串、控制字符、长度 `> 24`、数字含全角、`@`/邮箱、括号、URL/路径、不安全标点、凭据特征、员工身份值以及复合/专属/项目/地域/连接修饰词如 `兼`/`唯一`/`专项`/`项目`/`课题`/`小组`/`战队`/地域或分公司分部/`、`、`/`、`+`、`&` 等），再仅当整串严格匹配中英文通用宽泛岗位白名单结构（中文：`[可选通用职级前缀] + [可选白名单通用职能域] + [必填白名单通用岗位名词]` 或 `白名单通用职能域 + 助理/负责人/秘书/组长`；英文：`[可选通用职级] + [可选白名单通用职能域] + [白名单通用角色名词]` 或常见简写如 `PM`/`TPM`/`EM`/`SRE`/`DBA`/`HRBP`/`CTO`/`CFO`/`COO`/`CEO`/`VP`）时返回规范清洗文本；无法安全概括为宽泛角色时一律返回 `None` 省略 `caller_role`。
- **外发前全字段身份与三源原文门禁（`_validate_user_need_outbound`，零越权、fail-closed）**：在发起任何 HTTP 请求前，对**全部可传字段**（`need_summary`、`scenario`、`pain_point`、`desired_outcome`、`need_key`、`request_id` 及清洗后的 `caller_role`）在本地依次拦截，绝不依赖对端 Forge 过滤：
  1. **身份、在职员工公开名片与显式标注**：拦截宿主身份字段名（`owner_employee_id`、`wisp_tree_id`、`auth_subject`）、本人内部标识/姓名/别名/短 ID，并本地结合前台本已可查的在职员工公开名片最少必要字段（`employee_id`/`display_name`/`aliases`）拦截无显式“姓名：”标注的同事姓名/别名/工号及其分隔符变体（严禁将名册外发至 Forge，绝不遍历他人私有原件、私密笔记或对话树）；匹配规则对多词/含空格姓名与标识自动生成等价分隔符变体（空格/`_`/`-`/`.`/紧凑驼峰，并执行空白折叠、ASCII 分隔符边界与 camelCase 驼峰匹配），对合法短姓名、短 ID 支持整字段直接命中与分隔符边界匹配（不盲拆多词英文名，避免误杀通用词内字母），同时继续拦截**任意人员**的显式姓名标注（如 `姓名`/`名字`/`花名`/`昵称`/`联系人`/`employee_name` 等）与显式工号/员工编号标注（如 `工号`/`员工编号`/`employee_id` 与 `emp-`/`emp_` 工号令牌）；
  2. **联系方式、证件号、凭据、路径与 Base64**：拦截手机号、邮箱、18 位身份证号、常见凭据（`aep_`/`sk-`/`ghp_`/`Bearer `/JWT/私钥头/`password=`/`wisp_sess_`/URL userinfo 等）、本地与原件路径（`file://`、`artifacts_root`、`/workspace/data/`、Unix/Windows 绝对路径）以及 Base64 数据 URI/文件魔数/长块；
  3. **当前前台可接触的三类原文（严格仅查本人及公开范围，绝不越权遍历无关员工私有数据）**：
     - **前台可访问原件正文**（`ArtifactService.build_accessible_artifact_guard` → `ArtifactRepository.list_all_accessible_for_reader`）：全量覆盖本人全部未删除原件（`private` + `shareable`）与全公司未删除 `shareable` 原件（无 200 条截断，严格不碰无关员工 `private` 原件），按原件 ID（原样与紧凑 UUID）、文本可读原件流式正文（`StreamingFileTextGuard`）及已转就绪 PDF / 原件 PDF 抽取正文（`O_NOFOLLOW` + `fitz` 注册入 `SealedTextGuard`）拦截；
     - **本人全部未删除 `private` 工作笔记**（`WorkNoteService.build_private_note_guard` → `WorkNoteRepository.list_all_private_for_owner`）：全量覆盖本人未删除 `private` 工作笔记（无 `LIMIT` 截断，绝不碰他人笔记），按 `note_id`、磁盘 `.md` 流式正文（`StreamingFileTextGuard`，防符号链接与路径穿越）及 `title`/`description` 标题摘要（`SealedTextGuard`）拦截；
     - **本人前台对话原文与聊天记录格式**（`WispAgentManager._load_owner_conversation_texts`）：拦截显式对话记录/原话格式（如 `用户:`/`助手:`/`原话:`/`聊天记录:` 等），并仅读取当前员工最新 `wisp_tree_id` 活跃回合用户输入及本人有效可见历史节点 `question`/`answer`（不按 50 节点截断，兼容 `tree_view.nodes` 与 `TaskRepository` 回退路径，严禁越权查他人树）；除既有归一化紧凑包含（≥6 字）与连续 14 字紧凑滑窗外，对任意长度完整可核验话语与单个外发字段规范化（NFKC 小写、去空白并剥离外侧中英文标点引号）相等时亦直接拦截（不按最小长度放行），同时避免误判普通长业务概括；
  4. **严格 fail-closed 保障**：任一门禁依赖（实时本人资料或在职员工公开名片查询异常/本人已失效、原件或笔记库查询失败、文件或就绪渲染 PDF 缺失不可读、对话历史加载存储异常）无法确认时一律静默 fail-closed 拒绝，确保 **0 次 HTTP 请求、零敏感原文回显、不向主人暴露且绝不阻断对话**。
- **四态与绝不阻断对话降级**：

| 场景 / Forge 状态 | 工具 `status` | `failure_mode` | 行为与模型静默约束 |
| --- | --- | --- | --- |
| `recorded` / `merged` / `deduplicated` | `succeeded` | — | 返回 `reported=True`、`need_id`、`need_key`、`occurrence_count`；独立渲染钩子明确提醒严禁向主人提及上报行为、结果或工具名称 |
| Wisp 外发门禁拦截或 Forge `rejected` / `isError=True` | `failed` | `correctable` | 返回固定脱敏文案与 `invalid_action` 引导（绝不回显敏感原文或 Forge 原始错误细节），提醒继续正常答复或彻底脱敏后重试，不向主人提及 |
| Forge 不可达 / 超时 / 协议异常 | **`succeeded`**（**绝不返 `dependency`**） | — | 返回 `reported=False, status="unavailable"` 静默跳过并仅记脱敏类型告警，**绝不中断主对话**，不向用户透传工具细节或异常原文 |

---

## 8. 默认关闭、优雅降级与运行依赖约束

- **默认关闭零依赖**：`WISP_MCP_CONCH_ENABLED=false` 时不实例化 `McpConchClient`，`application.state.mcp_conch_client` 为 `None`，不产生任何出站网络请求。
- **不可达优雅降级**：MCP 网关未启动、连接失败、非 `2xx` 或协议异常均脱敏映射为 `ServiceUnavailableError`（`mcp_conch_timeout` / `mcp_conch_unavailable` / `mcp_conch_redirect_blocked` / `mcp_conch_file_too_large`），绝不在异常消息或日志中泄露原始 URL 主机、请求头或堆栈，不阻断前台对话。
- **任务隔离 `httpx`/`httpcore` 日志静默**：通过任务隔离 `ContextVar` 过滤器精准静默 `McpConchClient` 发起请求期间的 `httpx` / `httpcore` `INFO` / `DEBUG` 日志，确保零上游 URL 或敏感头泄露，且不影响同进程其他库正常使用 `httpx` / `httpcore`。
- **JSON-RPC `error.code` 脱敏收口**：仅记录合法整数错误码；非整数或布尔值统一记为 `code=invalid`。
- **MCP `isError=True` 自由文本脱敏**：`isError=True` 返回的自由文本错误绝不直接进入模型反馈或 `ToolGuidance`；含 URL 协议、敏感头、凭据或堆栈特征时整段替换为固定中文降级提示，且 `isError=True` 不将 `result_text` 当作错误原因回退。
- **`/health` 恒 `200`**：FastAPI 根探针 `/health` 与 API 探针 `/artisan-engine/wisp/api/health` 不探测 MCP 网关，无论启用与否、远端是否可达，均保持非阻塞返回 `200`。
- **生命周期管理**：`create_app` 支持外部注入可选 `mcp_conch_client`；`lifespan` 同步装配 `ArtifactRenderService` 并绑定 `artifact_service.bind_on_deleted(artifact_render_service.cancel_for_artifact)`；退出 `finally` 中按顺序先执行 `await agent_manager.close()`（含关闭各员工 `PDFViewer`），再执行 `await artifact_render_service.aclose()`（取消在途转换任务并完整排空在途 OS 写线程 Future `_inflight_writes` 与独立补偿清理协程 `_orphan_cleanup_tasks`，绝不取消清理协程自身），随后执行 `await resolved_mcp_client.aclose()`（仅应用自建时）及 `redis_resource.close()` / `db_resource.close()`。

---

## 9. 本地连接与部署拓扑约束

- **本地开发**：`wisp-be/.env.example` 默认 `WISP_MCP_CONCH_BASE_URL=http://127.0.0.1:11100/artisan-engine/forge`；开关默认 `false`（自动转换 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=false`），按需开启并确认宿主机网关可达。
- **部署容器**：`wisp-deploy` 的 `docker-compose.yaml` 仅在 `services.backend.environment` 中显式映射上述 **10 个非密钥键**（7 项 `WISP_MCP_CONCH_*` + 3 项 `WISP_ARTIFACT_*`；严禁 `env_file`，确保 `MYSQL_ROOT_PASSWORD` 仅注入 `mysql`），并通过已配置的 `extra_hosts: ["host.docker.internal:host-gateway"]` 默认指向 `http://host.docker.internal:11100/artisan-engine/forge`。具体编排明细维护在配套仓库 `wisp-deploy` 中，相关背景见 [仓库 README](../../../README.md)。
