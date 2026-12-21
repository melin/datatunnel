---
schemaVersion: '1.0'
id: TASK-CLI-010
type: task
title: 交互终端
domain: CLI
revision: 1
targetVersion: 5.0.0
status: IN_REVIEW
size: M
requirements:
- FR-CLI-009
designs:
- TDS-CLI-009
criteria:
- AC-FR-CLI-009-01
dependsOn:
- TASK-SQL-005
workPackage: D2.5
milestone: D2
components:
- cli
- core
verification:
- integration
---

# TASK-CLI-010 · 交互终端

## D2-B 交付

仅 TTY 进入 JLine 3。元命令与 SQL 分派隔离，SOURCE 经同一执行器处理。限制递归引用。为在执行语句分配 JobGroup，按输入和运行状态分别处理中断，关闭时释放会话。

## 回归

- A11 交互控制。回放多行、补全、全部元命令、Ctrl+C、Ctrl+D，并写入超过千条历史。预期非交互无横幅，取消后可继续，默认不落盘，启用时仅保留最近千条非敏感历史。
