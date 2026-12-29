# Temporal 持久化工作流接入底座

> **适用范围：** 本文档说明 `wisp-be` 中 Temporal 客户端延迟连接、非阻塞健康探测与配置校验底座（`app/config/temporal.py`、`app/infrastructure/temporal.py`）。当前阶段**不包含** `relay_miner` 业务工作流或 Activity 实现，且与 Neo4j 企业本体论存储零耦合。

---

## 1. 用途与适用范围

- **配置加载与校验**：`app/config/temporal.py` 定义强类型 `TemporalSettings`（`frozen=True`、`extra="forbid"`）与 `load_temporal_settings`，统一读取 `TEMPORAL_*` 环境变量。
- **延迟连接与健康探测**：`app/infrastructure/temporal.py` 提供 `connect_temporal_client`、`ping_temporal`、`TemporalDisabledError` 与 `TemporalHealthStatus`，保证未启用时零网络开销、启用时有限时探测且错误状态脱敏。
- **边界声明**：本底座仅提供接入能力，不注册生产 Worker，不包含后台事件挖掘（`relay_miner`）逻辑，不触碰 [企业本体论存储架构与数据契约](../../architecture/data/ontology-storage.md) 定义的 Neo4j 层。全局位置见 [项目说明](../../project.md) 与 [项目文档导航](../../readme.md)。

---

## 2. 配置项与校验契约

以下 4 项均为**非密钥配置**。加载顺序遵循进程环境变量优先于 `.env` 文件，且经 `load_temporal_settings` 读取与直接构造 `TemporalSettings` 模型存在校验区别：

- `TEMPORAL_ENABLED`：缺失、空字符串或纯空白均回退默认 `false`；非空时仅接受 `1 / true / yes / on` 或 `0 / false / no / off`（大小写不敏感，去首尾空白），其余非法值抛出 `ValueError`。
- `TEMPORAL_ADDRESS`、`TEMPORAL_NAMESPACE`、`TEMPORAL_TASK_QUEUE`：经 `load_temporal_settings` 加载时，**缺失或空字符串**会按 `env.get(...) or <default>` 回退默认值，**纯空白字符串**会触发校验失败并抛出 `ValueError`；直接构造 `TemporalSettings(...)` 时，空字符串与纯空白字符串均会被拒绝（非空字符串校验，首尾空白自动裁剪）。

| 环境变量 | 默认值 | 部署容器拓扑覆盖 | 校验与说明 |
| --- | --- | --- | --- |
| `TEMPORAL_ENABLED` | `false` | 由部署环境按需显式设置 | 布尔开关；缺失/空串/纯空白回退 `false`，默认关闭以保持零强依赖 |
| `TEMPORAL_ADDRESS` | `127.0.0.1:10723` | `temporal:7233` | Temporal gRPC 服务地址；env 缺失/空串取默认值，纯空白或直接构造空串抛 `ValueError` |
| `TEMPORAL_NAMESPACE` | `wisp` | `wisp` | Temporal 命名空间；env 缺失/空串取默认值，纯空白或直接构造空串抛 `ValueError` |
| `TEMPORAL_TASK_QUEUE` | `wisp-relay-miner` | `wisp-relay-miner` | 默认任务队列名称；env 缺失/空串取默认值，纯空白或直接构造空串抛 `ValueError` |

---

## 3. 默认关闭与探测失败/超时边界

### 3.1 默认关闭态（`TEMPORAL_ENABLED=false`）

- 严格零网络开销，**不会调用 `temporalio.client.Client.connect`**。
- `ping_temporal` 直接返回 `TemporalHealthStatus(enabled=False, ok=True, address=..., namespace=..., detail="disabled")`。
- `connect_temporal_client` 立即抛出 `TemporalDisabledError`，避免误用未启用的连接。
- FastAPI 根探针 `/health` 与 API 探针 `/artisan-engine/wisp/api/health` 均保持非阻塞正常返回 `200`，不影响前台业务启动。

### 3.2 启用态探测与超时脱敏（`TEMPORAL_ENABLED=true`）

- `connect_temporal_client(settings, timeout_seconds=10.0)` 通过 `asyncio.wait_for` 限制建连耗时。
- `ping_temporal(settings, timeout_seconds=5.0)` 分别以 `timeout_seconds` 约束建连与 `client.service_client.check_health()`：
  - 健康响应为真：返回 `TemporalHealthStatus(enabled=True, ok=True, ..., detail="serving")`；
  - 健康响应为假：返回 `TemporalHealthStatus(enabled=True, ok=False, ..., detail="not_serving")`；
  - 建连失败、健康检查异常或超时（`TimeoutError`）：捕获异常并返回 `TemporalHealthStatus(enabled=True, ok=False, ..., detail=type(exc).__name__)`。
- **脱敏约束**：`detail` 仅记录异常类名（如 `TimeoutError`、`RuntimeError`），绝不回显原始异常消息、凭据信息或堆栈。

---

## 4. 本地开发容器与部署拓扑约束

- **本地开发容器**：`wisp-temporal-dev` 仅绑定回环地址 `127.0.0.1:10723`（gRPC）与 `127.0.0.1:10823`（Web UI），挂载 SQLite 持久命名卷 `wisp-temporal-dev-data`，健康检查命令为 `temporal operator cluster health`。日常启停命令见 [仓库 README](../../../README.md)。
- **部署拓扑隔离**：部署编排中 `backend` 服务以显式环境变量接收 `TEMPORAL_*`（并将 `TEMPORAL_ADDRESS` 固定为 `temporal:7233`），不使用 `env_file` 全量穿透，具体编排维护在配套部署仓库 `wisp-deploy` 中，本文档不复制 Compose 明细。

---

## 5. 测试与离线回放前提

相关自动化测试位于 `tests/test_temporal_infra.py`，覆盖以下四类校验：

1. **配置加载与校验**：默认值、`.env` 覆盖、进程环境变量覆盖，以及非法布尔值/空白字段抛 `ValueError`。
2. **禁用态零依赖验证**：直接拦截 `temporalio.client.Client.connect` 并断言 **0 次调用**，验证 `ping_temporal` 返回 `TemporalHealthStatus(enabled=False, ok=True, detail="disabled")`、`connect_temporal_client` 抛出 `TemporalDisabledError`，以及 `/health`、`/artisan-engine/wisp/api/health` 返回 `200`。
3. **启用态探测失败与超时边界**：模拟 `Client.connect` 抛含敏感文本的异常、建连超时、健康检查返回 `True/False` 及健康检查超时，验证 `detail` 脱敏且不抛出未捕获异常。
4. **真实离线历史回放验证**：在 `WorkflowEnvironment.start_time_skipping()` 内运行冒烟工作流并 `fetch_history()`，**完全退出测试环境后**使用 `temporalio.worker.Replayer(workflows=[...]).replay_workflow(history, raise_on_replay_failure=True)` 执行纯离线回放；同时使用同名不兼容工作流定义复放同一历史，确认失配时严格抛出 `workflow.NondeterminismError`。

> **测试前提与沙箱约束：**
> - `WorkflowEnvironment.start_time_skipping()` 在**首次运行**时需联网自动下载 Temporal SDK 测试服务器二进制（或在离线环境中预先下载并缓存/预置）；缓存完成后可完全离线复跑，`Replayer` 阶段始终纯离线运行。
> - Temporal 默认确定性工作流沙箱会导入定义 `@workflow.defn` 的模块；因此工作流定义模块应保持纯确定性，不要在模块顶层或工作流代码（包括 `workflow.run`）内导入会触发 `Path.resolve()` 等非确定性操作的宿主模块（如 `app.config.env`），相关宿主依赖应放在沙箱外的 Activity 实现、Worker 或应用启动代码中（当测试文件同模块包含 `@workflow.defn` 时，宿主导入仅可留在沙箱外的普通测试函数或独立测试模块中）。
