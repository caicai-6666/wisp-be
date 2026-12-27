# 项目文档导航

> **说明：** 本页是 `灵犀（Wisp）后端服务` 文档的统一入口。新增或修改专题文档时，请按 [文档撰写风格手册](documentation.md) 选择分类并同步更新本页；**尚未建立的专题不预留无效链接**。

---

## 从哪里开始

| 当前目标 | 建议阅读 |
| --- | --- |
| 首次了解项目、准备本地环境与启动服务 | [仓库 README](../README.md) |
| 了解开发强约束、代码分层与协作约定 | [项目开发规范](../AGENTS.md) |
| 了解项目定位、系统边界与待确认业务事项 | [项目说明](project.md) |
| 新建、修改、命名或审查项目文档 | [文档撰写风格手册](documentation.md) |
| 查找服务前缀、全局约定或查阅前台个人 Wisp 对外接口契约 | [API 接口总览](api/readme.md)、[前台个人 Wisp API](api/wisp-foreground.md) 与 [接口契约样板](api/template.md) |
| 了解前台个人 Wisp 架构、3 组 8 工具与方案 A 协同协议 | [前台个人 Wisp 系统架构与协同契约](architecture/system/wisp-agent-architecture.md) |
| 了解前台上下文 5 层装配、三层记忆（选法 A）、工具契约与语音提醒 | [前台个人 Wisp 上下文、交互与工具精确契约](architecture/system/wisp-context-and-interaction.md) |
| 定义数据库表、状态机、DTO 或存储契约 | [前台个人 Wisp MySQL 8.4 五表数据契约](architecture/data/wisp-mysql-schema.md)、[企业本体论存储架构与数据契约](architecture/data/ontology-storage.md) 与 [数据契约样板](architecture/data/template.md) |
| 编写新业务场景与能力说明文档 | [业务能力样板](capability/application/template.md) |
| 执行功能上线前六维验收 | [通用验收清单](standard/acceptance.md) |
| 设计评估实验并追加 `analysis.md` | [实验验证规范](standard/experiment.md) |
| 新增或修改模型提示词与工具参数 Schema | [提示词工程规范](standard/prompt-engineering.md) |
| 设计多轮 Agent 上下文分层与失败轨迹清理 | [多轮 Agent 上下文与记忆管理规范](standard/agent-context-management.md) |
| 设计工具结构化结果与模型可读正文分离渲染 | [工具反馈渲染规范](standard/tool-feedback.md) |

---

## 目录结构

```text
description/
  project.md                 项目定位、系统边界与全局阅读入口
  documentation.md           文档组织、命名、排版与维护规范
  readme.md                  文档统一导航（本文件）
  standard/                  跨模块开发、验收与实验规范
  api/                       面向外部调用方的接口契约
  architecture/
    system/                  跨模块系统边界、总体流程与全局状态机
    workflow/                多步骤状态流转或独立工作流文档包
    data/                    持久化存储、DTO 与数据契约
  capability/
    application/             可复用的业务应用能力说明
    infrastructure/          外部依赖、部署编排与观测运维能力
```

`description/` 根目录固定仅保留 `project.md`、`documentation.md` 与 `readme.md` 三个文件；`architecture/` 与 `capability/` 根目录不直接平铺文档。

---

## 规范索引

- [文档撰写风格手册](documentation.md)：约束文档命名、分层、排版、API 目录格式与零死链维护。
- [通用验收清单](standard/acceptance.md)：覆盖正常路径、越权边界、重复并发、中断重启、外部超时与回滚脱敏。
- [实验验证规范](standard/experiment.md)：规定实验方案、运行产物契约与只追加 `analysis.md` 分析格式。
- [提示词工程规范](standard/prompt-engineering.md)：规定模型视角隔离、稳定前缀与 JSON Schema 字段描述标准。
- [多轮 Agent 上下文与记忆管理规范](standard/agent-context-management.md)：规定六层上下文生命周期与纠错轨迹清理协议。
- [工具反馈渲染规范](standard/tool-feedback.md)：规定程序结构化结果与模型可读正文分离及渲染钩子设计。

---

## 样板与接口入口

- **API 接口**：[API 接口总览](api/readme.md) | [前台个人 Wisp API](api/wisp-foreground.md) | [接口契约样板](api/template.md)
- **系统架构**：[前台个人 Wisp 系统架构与协同契约](architecture/system/wisp-agent-architecture.md) | [前台个人 Wisp 上下文、交互与工具精确契约](architecture/system/wisp-context-and-interaction.md)
- **数据契约**：[前台个人 Wisp MySQL 8.4 五表数据契约](architecture/data/wisp-mysql-schema.md) | [企业本体论存储架构与数据契约](architecture/data/ontology-storage.md) | [数据契约样板](architecture/data/template.md)
- **应用能力**：[业务能力样板](capability/application/template.md)

---

## 导航维护约定

1. 新建文档前先确认阅读目的，再归入对应目录（不要机械镜像代码目录结构）。
2. 一项规则或契约只保留一份主文档，其余文档使用相对链接引用。
3. 新增、移动或重命名文档时，必须同步更新本导航页与所有入站相对链接，确保零死链。
