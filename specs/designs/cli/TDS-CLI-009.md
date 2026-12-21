---
schemaVersion: '1.0'
id: TDS-CLI-009
type: design
title: 交互终端
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-009
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-CLI-009 · 交互终端

## 接口与执行流程

仅 TTY 进入 JLine 3。元命令与 SQL 分派隔离，SOURCE 经同一执行器处理。限制递归引用。为在执行语句分配 JobGroup，按输入和运行状态分别处理中断，关闭时释放会话。

## 验证边界

- AC-FR-CLI-009-01 由 cli/core 保证。回放多行、补全、全部元命令、Ctrl+C、Ctrl+D，并写入超过千条历史，核对非交互无横幅，取消后可继续，默认不落盘，启用时仅保留最近千条非敏感历史。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
