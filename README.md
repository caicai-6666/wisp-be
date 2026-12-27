# 灵犀（Wisp）后端服务

`wisp-be` 后端服务，负责企业运转本体论（Enterprise Ontology）的持续构建、证据链确权与治理，以最低人类摩擦成本为下游规划、构建与运行提供真实、可溯源、合规隔离且可行动的企业上下文。

> 开发协作规范见 [`AGENTS.md`](AGENTS.md)，详细项目说明与架构设计见 [`description/readme.md`](description/readme.md)。

---

## 目录结构

```text
wisp-be/
├── AGENTS.md                 # 项目开发协作规范
├── README.md                 # 仓库快速入口（本文件）
├── .env.example              # 环境变量示例模板（真实凭据放 .env）
├── .gitignore                # 白名单式版本控制规则
├── .dockerignore             # 容器构建上下文忽略规则
├── app/                      # 后端应用核心源码（分层架构）
├── assets/                   # 应用只读静态资源
├── data/                     # 真实运行数据目录（不入库）
├── tests/                    # 自动化测试、虚构样本与临时产物
├── experiment/               # 实验验证方案、产物与分析日志
└── description/              # 项目权威文档树
```

---

## 本地开发与启动

### 1. 准备环境变量

```bash
cp .env.example .env
# 按本地实际依赖修改 .env 中的数据库连接、外部服务地址与密钥
```

### 2. 本机 Neo4j 与 MySQL 开发容器连接及日常启停

核心本体图数据库选用 `Neo4j 5.26 Community（LTS）`，完整存储架构、原语与索引契约见 [企业本体论存储架构与数据契约](description/architecture/data/ontology-storage.md)。开发期不使用 `wisp-deploy` 编排文件，容器首次初始化与基线 Schema 参见 `wisp-deploy` 说明。

- **Neo4j 开发容器名**：`wisp-neo4j-dev`
- **仅回环绑定地址**：`127.0.0.1:10474`（Neo4j Browser HTTP）与 `127.0.0.1:10687`（Bolt）
- **凭据说明**：用户名 `neo4j`，本地开发密码仅填写在已被 `.gitignore` 忽略的 `wisp-be/.env` 中（对应 `NEO4J_PASSWORD`），严禁写入 `.env.example` 或提交入库。

```bash
# 日常启停本机 Neo4j 开发容器
docker start wisp-neo4j-dev
docker stop wisp-neo4j-dev
```

平面 2 关系型治理与台账库选用 `MySQL 8.4 LTS`，完整五表契约见 [前台个人 Wisp MySQL 8.4 五表数据契约](description/architecture/data/wisp-mysql-schema.md)（与 `agent-core` 5 张框架表同库共存，合计 10 张表）。

- **MySQL 开发容器名**：`wisp-mysql-dev`
- **仅回环绑定地址**：`127.0.0.1:10306`（映射容器内 `3306`）
- **凭据说明**：默认库名/用户名 `wisp`，本地开发密码（含可选管理用 `MYSQL_ROOT_PASSWORD`）仅填写在已被 `.gitignore` 忽略的 `wisp-be/.env` 中，严禁写入 `.env.example` 或提交入库。

```bash
# 日常启停本机 MySQL 开发容器
docker start wisp-mysql-dev
docker stop wisp-mysql-dev
```

### 3. 安装依赖与启动服务

本项目要求 **Python 3.12（`>=3.12,<3.13`）**，通过 `pyproject.toml` 以标准包依赖接入公开仓库 `agent-core[mysql,hy-memory]` 与 `presence[fastapi]`（严禁复制上游源码）。本地开发请在专属 `.venv` 中安装：

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -e ".[dev]"
python -m pip check
```

支持两种完全一致的启动方式（**无 `/dev` 前缀**，默认读取 `.env` 中的 `APP_PORT=10000` 与 `APP_PATH_PREFIX=/artisan-engine/wisp/api`）：

```bash
# 方式 1：模块方式启动
python -m app.main

# 方式 2：IDE 直接点击运行 app/main.py（或命令行等价运行）
python app/main.py
```

启动后默认入口地址：

- **业务 API 前缀**：`http://127.0.0.1:10000/artisan-engine/wisp/api`
- **根健康探针（容器探针用）**：`http://127.0.0.1:10000/health`
- **API 健康探针（网关/前端用）**：`http://127.0.0.1:10000/artisan-engine/wisp/api/health`
- **交互文档 / Schema**：`http://127.0.0.1:10000/docs`、`http://127.0.0.1:10000/openapi.json`

### 4. 运行测试

```bash
# 测试连接本机 wisp-mysql-dev（127.0.0.1:10306），自动建删独立临时库 wisp_test_*，不污染 wisp 业务库与 data/
.venv/bin/pytest -v
```

---

## 文档与规范入口

- [项目总览与边界](description/project.md)
- [项目文档导航](description/readme.md)
- [文档撰写风格手册](description/documentation.md)
- [API 接口总览](description/api/readme.md)
- [前台个人 Wisp 系统架构与协同契约](description/architecture/system/wisp-agent-architecture.md)
- [前台个人 Wisp MySQL 8.4 五表数据契约](description/architecture/data/wisp-mysql-schema.md)
- [企业本体论存储架构与数据契约](description/architecture/data/ontology-storage.md)
- [通用验收清单](description/standard/acceptance.md)
- [实验验证规范](description/standard/experiment.md)
- [提示词工程规范](description/standard/prompt-engineering.md)
- [多轮 Agent 上下文与记忆管理规范](description/standard/agent-context-management.md)
- [工具反馈渲染规范](description/standard/tool-feedback.md)
