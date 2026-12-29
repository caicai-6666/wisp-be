# 灵犀（Wisp）后端服务

`wisp-be` 后端服务，负责企业运转本体论（Enterprise Ontology）的持续构建、证据链确权与治理，以最低人类摩擦成本为下游规划、构建与运行提供真实、可溯源、合规隔离且可行动的企业上下文。

> 开发协作规范见 [`AGENTS.md`](AGENTS.md)，详细项目说明与架构设计见 [`description/readme.md`](description/readme.md)。

---

## 目录结构

```text
wisp-be/
├── AGENTS.md                       # 项目开发协作规范
├── README.md                       # 仓库快速入口（本文件）
├── Dockerfile                      # 生产镜像构建文件（非 root 运行，容器内监听 8000）
├── pyproject.toml                  # Python 3.12 依赖与 pytest 配置清单
├── .env.example                    # 环境变量示例模板（真实凭据放 .env）
├── .gitignore                      # 白名单式版本控制规则
├── .dockerignore                   # 容器构建上下文忽略规则
├── app/                            # 后端应用核心源码（单向分层架构）
│   ├── main.py                     # FastAPI ASGI 组合根与本地直启入口
│   ├── cli.py                      # 管理 CLI（provision-pin / run-relay-miner / run-temporal-worker / run-guidance-patrol）
│   ├── config/                     # 强类型环境变量加载与校验
│   ├── router/                     # HTTP / SSE / WebSocket 路由入口
│   ├── schema/                     # 请求与响应 DTO
│   ├── service/                    # 业务用例编排、认证适配器与客户端事件中心
│   ├── model/                      # 领域实体、DAG、思考档位与错误模型
│   ├── repository/                 # MySQL 持久化仓储
│   ├── infrastructure/             # MySQL / Redis / Temporal / Forge MCP 适配层
│   ├── agent/                      # 跨 Agent 共享模型与 hy-memory 装配
│   │   ├── wisp/                   # 前台个人 Wisp 提示词、运行时编排与专属 tool/
│   │   ├── employee_finder/        # 可复用双层员工检索子 Agent
│   │   └── relay_miner/            # 后台跨员工交互事件链挖掘 Agent 与 Temporal Workflow/Activity
│   └── tool/                       # 跨 Agent 通用工具基础能力与框架内置工具增强
├── assets/                         # 应用只读静态资源
├── data/                           # 真实运行数据目录（不入库）
├── tests/                          # 自动化测试、虚构样本与临时产物
├── experiment/                     # 实验验证方案、产物与分析日志
└── description/                    # 项目权威文档树
```

---

## 本地开发与启动

### 1. 准备环境变量

```bash
cp .env.example .env && chmod 600 .env
# 按本地实际依赖修改 .env 中的数据库连接、外部服务地址与密钥
```

#### Entrance 统一通行证与零明文接入说明

- 推荐在 `.env` 中仅保存非敏感路径引用 `ENTRANCE_PASS_FILE=~/.config/artisan/entrance-pass`（文件权限必须严格 `0600` 且属主为当前用户），严禁将 `aep_` 令牌原文或私有网关域名写入 `.env`、`.env.example`、日志或 Git。
- 模块优先级：`LLM_ENTRANCE_PASS_FILE` / `HY_MEMORY_ENTRANCE_PASS_FILE` / `VOICE_ENTRANCE_PASS_FILE` → 顶层 `ENTRANCE_PASS_FILE` → 显式 `*_BASE_URL` / `*_API_KEY`；同一模块同时配置通行证文件与显式 URL/API Key 时将启动早失败。
- 主对话与记忆抽取在 Entrance/通行证模式下**严格白名单仅放行单模型 `deepseek-flash`**（拒绝 `deepseek-v4-pro` 及其他任意模型；通行证模式下锁定 `entrance` 协议防绕过，保留未配置待命与非 Entrance 直连兼容），默认上下文窗口 `LLM_CONTEXT_WINDOW_TOKENS=1000000`（1M）与输出上限 `LLM_MAX_COMPLETION_TOKENS=16000`（`entrance` 强校验 `1~16000`）；`LLM_TOKEN_COUNTER_MODE=gateway` 复用 `/v1/tokenize` 精确计数。
- `hy-memory` 支持 `HY_MEMORY_LLM_PROTOCOL=entrance`、`HY_MEMORY_EMBEDDING_SEND_DIMENSIONS=false`（如 `qwen3-vl-embedding` 2560 维），宿主在引擎生命周期内自动通过 `agent_core.hy_memory.redaction` 挂载脱敏 Filter 防止私有网关地址写入日志；语音通过 `VOICE_ENTRANCE_PASS_FILE` / `ENTRANCE_PASS_FILE` 共享同一 `Door` 并搭配本地免费 `silero` VAD。
- 文字 `POST /chat/stream` 与语音 `POST /voice/ticket` / `PATCH /voice/thinking-effort` / Bearer 直连 query 支持无状态四档 `thinking_effort`（`"none" | "low" | "medium" | "high"`，默认 `"none"` 关闭思考 → Entrance `enable_thinking: false`，其余三档开启思考并映射 `low`/`medium`/`xhigh`，后端零落库、不改 `/me`）。

### 2. 本机 Neo4j、MySQL、Redis 与 Temporal 开发容器连接及日常启停

核心本体图数据库选用 `Neo4j 5.26 Community（LTS）`，完整存储架构、原语与索引契约见 [企业本体论存储架构与数据契约](description/architecture/data/ontology-storage.md)。开发期不使用 `wisp-deploy` 编排文件，容器首次初始化与基线 Schema 参见 `wisp-deploy` 说明。

- **Neo4j 开发容器名**：`wisp-neo4j-dev`
- **仅回环绑定地址**：`127.0.0.1:10474`（Neo4j Browser HTTP）与 `127.0.0.1:10687`（Bolt）
- **凭据说明**：用户名 `neo4j`，本地开发密码仅填写在已被 `.gitignore` 忽略的 `wisp-be/.env` 中（对应 `NEO4J_PASSWORD`），严禁写入 `.env.example` 或提交入库。

```bash
# 日常启停本机 Neo4j 开发容器
docker start wisp-neo4j-dev
docker stop wisp-neo4j-dev
```

平面 2 关系型治理与台账库选用 `MySQL 8.4 LTS`，完整十一表契约见 [前台个人 Wisp MySQL 8.4 十一表数据契约](description/architecture/data/wisp-mysql-schema.md)（含 `wisp_employee_pins`、`wisp_events`、`wisp_event_items`、`wisp_event_edges`、`wisp_external_references`、`wisp_chat_turn_citations` 与 Guidance Box 版 `wisp_guidance_notes`；`wisp_work_notes` 经增量迁移 `009-work-notes-filesystem.sql` 升级为 20 列轻索引表，Markdown 正文单一事实来源迁至平面 3 `DATA_DIR/work_notes/<employee_id>/<relative_path>`；`wisp_artifacts` 经增量迁移 `010-artifact-rendered-pdf.sql` 追加 10 个标准 PDF 渲染件元数据列，原件恒存 `DATA_DIR/artifacts/<employee_id>/<artifact_id>.<orig_ext>`、转换渲染 PDF 惰性落盘 `DATA_DIR/artifacts_rendered/<employee_id>/<artifact_id>.pdf`；`009` 与 `010` 均暂未在实机业务库 `wisp` 自动执行，与 `agent-core` 5 张框架表同库共存，合计 16 张表）。支持通过 `python -m app.cli run-guidance-patrol` 手动执行一次 Guidance Box 过期与提醒耗尽巡检（应用内周期巡检开关 `WISP_GUIDANCE_PATROL_ENABLED` 默认 `false`），并提供 `WISP_WORK_NOTE_MAX_BYTES=524288`、`WISP_WORK_NOTE_READ_MAX_LINES=200`、`WISP_WORK_NOTE_MAX_FILES_PER_EMPLOYEE=500` 三项笔记策略上限。

- **MySQL 开发容器名**：`wisp-mysql-dev`
- **仅回环绑定地址**：`127.0.0.1:10306`（映射容器内 `3306`）
- **凭据说明**：默认库名/用户名 `wisp`，本地开发密码（含可选管理用 `MYSQL_ROOT_PASSWORD`）仅填写在已被 `.gitignore` 忽略的 `wisp-be/.env` 中，严禁写入 `.env.example` 或提交入库。

```bash
# 日常启停本机 MySQL 开发容器
docker start wisp-mysql-dev
docker stop wisp-mysql-dev
```

统一 7 天滑动续期单端唯一会话（后登踢前：`wisp:session:<sha256>` 与 `wisp:active-session:<employee_id>` 由 Redis Lua 原子互踢、条件登出并同步续期；新登录 `POST /auth/login` 原子替换 `wisp:active-session:<employee_id>`，即刻以 `event: session.replaced`（`{"reason":"session_replaced"}`）踢断旧 SSE `/events/stream` 并以关闭码 `4409` `session_replaced` 踢断旧 `/voice/ws`；同会话第二个 `/voice/ws` 连接（如第二浏览器标签页）**仅**以 `4409` `session_replaced` 替换旧 `/voice/ws`，不踢断 SSE；登出 `POST /auth/logout` 仅在 `wisp:active-session:<employee_id>` 仍匹配被吊销摘要时条件删除之，并仅按被吊销摘要以 `event: session.replaced`（`{"reason":"logged_out"}`）关闭对应 SSE、以 `4401` `logged_out` 关闭对应 `/voice/ws`）、PIN 防爆破限流与绑定内存态 `session_hash` 的语音 WS 一次性票据存储选用 `Redis 7`（`appendonly yes`、`maxmemory 256mb`、`noeviction`）。

- **Redis 开发容器名**：`wisp-redis-dev`
- **仅回环绑定地址**：`127.0.0.1:10379`（映射容器内 `6379`）
- **凭据说明**：本地开发密码仅填写在已被 `.gitignore` 忽略的 `wisp-be/.env` 中（对应 `REDIS_PASSWORD`），严禁写入 `.env.example` 或提交入库。

```bash
# 日常启停本机 Redis 开发容器
docker start wisp-redis-dev
docker stop wisp-redis-dev
```

后台持久化工作流引擎选用 `Temporal`（单容器 SQLite 持久化命名卷 `wisp-temporal-dev-data`，默认 `TEMPORAL_ENABLED=false` 不阻断 `/health` 与前台业务；接入配置、探测边界与离线回放前提见 [Temporal 持久化工作流接入底座](description/capability/infrastructure/temporal-integration.md)）。

- **Temporal 开发容器名**：`wisp-temporal-dev`
- **仅回环绑定地址**：`127.0.0.1:10723`（gRPC）与 `127.0.0.1:10823`（Web UI）
- **默认配置**：`TEMPORAL_NAMESPACE=wisp`、`TEMPORAL_TASK_QUEUE=wisp-relay-miner`（非密钥项，见 `.env.example`）

```bash
# 日常启停本机 Temporal 开发容器
docker start wisp-temporal-dev
docker stop wisp-temporal-dev
```

匠擎工坊 Forge / 外部通用能力 MCP 网关（`artisan_conch` + 静默 `report_user_need`）默认关闭（`WISP_MCP_CONCH_ENABLED=false`，零网络开销且不阻断 `/health` 与前台业务）；按需开启时本地默认指向 `http://127.0.0.1:11100/artisan-engine/forge`，默认阻断 `sensitivity_level == "sensitive"` 原件外发与自动转换；支持通过 `WISP_ARTIFACT_AUTO_CONVERT_ENABLED=true`（须同时启用 `WISP_MCP_CONCH_ENABLED=true`）在上传原件时经 `artisan_conch`（`caller_app="wisp-ingest"`）自动转标准可读 PDF（默认 `WISP_ARTIFACT_CONVERT_SYNC_WAIT_SECONDS=15` 短同步等待窗超时转进程内受控后台续接、`WISP_ARTIFACT_CONVERT_ALLOW_SENSITIVE=false`），完整 10 项非密钥配置、同源 SSRF 校验、六态/四态语义、进度桥接与静默 `report_user_need` 契约见 [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](description/capability/infrastructure/mcp-conch-integration.md)。

### 3. 安装依赖与启动服务

本项目要求 **Python 3.12（`>=3.12,<3.13`）**，通过 `pyproject.toml` 以标准包依赖接入公开仓库 `agent-core[mysql,hy-memory,pdf]@bf7b6e25b5a077588337bac92123ad2eae344a75`（补齐 `pymupdf`/`Pillow` 视觉阅读依赖以支撑原生 `PDFViewer`，锁定提交不漂移上游 HEAD）与 `presence[fastapi]`（严禁复制上游源码），`httpx>=0.27,<1` 已提升为正式运行时依赖以支撑 Forge / MCP 网关客户端。本地开发请在专属 `.venv` 中安装：

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -e ".[dev]"
python -m pip check
```

支持两种完全一致的启动方式（**无 `/dev` 前缀**，默认读取 `.env` 中的 `APP_PORT=10000` 与 `APP_PATH_PREFIX=/artisan-engine/wisp/api`；本地与容器入口均显式关闭 Uvicorn 默认 `proxy_headers`，统一由 `AUTH_TRUSTED_PROXY_CIDRS` 单一白名单控制是否解析转发头，默认不信任任何转发头）：

```bash
# 方式 1：模块方式启动
python -m app.main

# 方式 2：IDE 直接点击运行 app/main.py（或命令行等价运行）
python app/main.py
```

启动后默认入口地址（本地开发与容器部署端口差异说明）：

- **本地开发默认监听**：`127.0.0.1:10000`（由 `APP_PORT=10000` 控制）
  - **业务 API 前缀**：`http://127.0.0.1:10000/artisan-engine/wisp/api`
  - **根健康探针（容器探针兼容）**：`http://127.0.0.1:10000/health`
  - **API 健康探针（网关/前端用）**：`http://127.0.0.1:10000/artisan-engine/wisp/api/health`
  - **交互文档 / Schema**：`http://127.0.0.1:10000/docs`、`http://127.0.0.1:10000/openapi.json`
- **容器镜像（`Dockerfile`）与编排差异**：容器内固定以非 root 用户 `app` 运行 Uvicorn 监听 `0.0.0.0:8000`（`EXPOSE 8000`、`--no-proxy-headers`），内置 `HEALTHCHECK` 探测 `http://127.0.0.1:8000/health`；`wisp-deploy` 默认将宿主机 `${BACKEND_PORT:-10000}` 映射至容器 `8000`（容器内注入 `APP_PORT=8000`、`DATA_DIR=/workspace/data`），前端 Nginx 经 `backend:8000` 反向代理。独立校验镜像构建可执行：

```bash
docker build -t wisp-be:local .
```

### 4. 签发或轮换 6 位登录 PIN 码与运行测试

```bash
# 单事务原子创建/按需更新员工并签发随机 6 位原始 ASCII 数字 PIN
# （更新既有员工时未传字段与停用状态均保留原值；非交互终端必须使用 --pin-output-file 独占写入 0600 文件，stdout 绝不回显明文 PIN）
.venv/bin/python -m app.cli provision-pin \
  --employee-id emp-demo \
  --display-name "示例员工" \
  --department "交付中心" \
  --title "项目经理" \
  --pin-output-file ./tests/tmp/demo-pin.txt

# 交互终端（stderr 为 TTY）可直接一次性查看随机 PIN，亦可显式传 --pin 000123（同样不回显至 stdout）
# 可选参数：--one-time、--expires-hours 24、--keep-existing
# 预期错误以脱敏 JSON 写入 stderr（无堆栈），并回滚整笔事务无副作用。

# 测试连接本机 wisp-mysql-dev（127.0.0.1:10306）与 wisp-redis-dev（127.0.0.1:10379），
# 自动建删独立临时库 wisp_test_* 与临时 Redis 键前缀 wisp_test_*，不污染 wisp 业务库与 data/
# 说明：Temporal 时间跳跃冒烟首次运行需下载或预置 SDK 测试服务器二进制，缓存后离线可用且由 Replayer 离线回放
.venv/bin/pytest -v

# 后台跨员工交互事件链挖掘（默认 RELAY_MINER_ENABLED=false 不自动烧 Token）
.venv/bin/python -m app.cli run-relay-miner --local --dry-run
.venv/bin/python -m app.cli run-temporal-worker --ensure-schedule
```

---

## 文档与规范入口

- [项目总览与边界](description/project.md)
- [项目文档导航](description/readme.md)
- [文档撰写风格手册](description/documentation.md)
- [API 接口总览](description/api/readme.md)
- [前台个人 Wisp API（含单端唯一登录互踢、工作笔记文件系统轻索引与 `DELETE /work-notes/{note_id}`、上传原件自动转标准 PDF 与 100% 恒发原件下载预览 `/artifacts/{artifact_id}/download`、两信号文件事件 SSE `/events/stream` 与回执 `/surfaces/{surface_id}/action`）](description/api/wisp-foreground.md)
- [前台个人 Wisp 系统架构与协同契约（3 组 16 工具 / 默认 29 静态 + 1 动态 = 30 函数 · 开启 Forge 双工具时 31 静态 + 1 动态 = 32 函数 · 神经互联脉络）](description/architecture/system/wisp-agent-architecture.md)
- [前台个人 Wisp 上下文、交互与工具精确契约](description/architecture/system/wisp-context-and-interaction.md)
- [后台跨员工交互事件链挖掘 Agent 架构](description/architecture/system/relay-miner-architecture.md)
- [前台个人 Wisp MySQL 8.4 十一表数据契约](description/architecture/data/wisp-mysql-schema.md)
- [企业本体论存储架构与数据契约](description/architecture/data/ontology-storage.md)
- [Temporal 持久化工作流接入底座](description/capability/infrastructure/temporal-integration.md)
- [匠擎工坊 Forge / MCP 网关（`artisan_conch` 与静默 `report_user_need`）接入底座](description/capability/infrastructure/mcp-conch-integration.md)
- [通用验收清单](description/standard/acceptance.md)
- [实验验证规范](description/standard/experiment.md)
- [提示词工程规范](description/standard/prompt-engineering.md)
- [多轮 Agent 上下文与记忆管理规范](description/standard/agent-context-management.md)
- [工具反馈渲染规范](description/standard/tool-feedback.md)
