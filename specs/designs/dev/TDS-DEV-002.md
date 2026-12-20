---
schemaVersion: '1.0'
id: TDS-DEV-002
type: design
title: 分支生命周期
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-DEV-006
references:
- docs/planning/branch-decisions.md
---

# TDS-DEV-002 · 分支生命周期

## AC-TR-DEV-006-01 的实现

按目标 SHA 执行 git merge-base --is-ancestor，分支命名白名单和工作树状态与 PR、检查结果共同决定清理资格。仅输出计划，不直接删除。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
