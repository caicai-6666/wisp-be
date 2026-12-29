# API 接口总览

本文件汇总 `灵犀（Wisp）后端服务`（`wisp-be`）的所有对外接口契约。业务接口统一使用 `<API前缀>`，默认响应媒体类型为 `application/json`（流式接口按对应章节使用 `text/event-stream`）。

> **说明：** 机器可读 Schema 由运行时 OpenAPI（`/openapi.json` 与 `/docs`）提供；本目录维护跨接口业务语义、错误约定与可复制调用示例，两者变更时必须同步。

---

## 接口目录

| 接口 | 方法 | 完整路径 |
| --- | --- | --- |
| [前沿/前台认证与个人信息接口（`GET /auth/providers`、`POST /auth/login`、`POST /auth/logout`、`GET /me`、`PATCH /me/voice-dnd`）、原件下载预览（`GET /artifacts/{artifact_id}/download`）、两信号端侧文件事件流（`GET /events/stream`、`POST /surfaces/{surface_id}/action`）及前台个人 Wisp API](wisp-foreground.md#服务存活探针) | `GET/POST/PATCH/DELETE/WS` | `/artisan-engine/wisp/api/*`（探针含根 `/health`） |
| [接口契约编写样板（新增接口请复制改名）](template.md#示例接口名称) | `POST` | `<API前缀>/example/{resource_id}` |

---

## 通用约定

1. **基础访问地址**：本地默认地址为 `http://127.0.0.1:10000/artisan-engine/wisp/api`（容器探针另行保留根路径 `/health`，无 `/dev` 前缀）；容器或网关部署后的前缀变更时，请同步核对 `.env.example` 与部署说明。
2. **认证与身份**：除 `/health`、`/auth/providers` 与 `/auth/login` 外，统一使用 `Authorization: Bearer <opaque_session_token>`（Redis 仅保存 SHA-256 摘要，默认 7 天滑动续期，每次鉴权复查 `wisp_employees.status == 'active'`）；当前落地 `web_pin` 6 位纯数字 PIN 码登录并预留 `dingtalk_h5` / `feishu_h5` 适配器接口。服务端强制解析可信 `owner_employee_id`，严禁信任客户端直传的 `employee_id` 或角色 Header。
3. **统一错误与脱敏**：错误响应返回结构化业务错误码与面向调用方的安全提示，禁止暴露内部异常堆栈或敏感字段。
4. **维护要求**：新增、删除或修改接口后，须同步更新对应资源文档顶部的 `## 接口目录` 与上表；新增业务接口文档请复制 [接口契约编写样板](template.md) 并按小写 kebab-case 命名。
