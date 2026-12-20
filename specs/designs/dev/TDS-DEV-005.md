---
schemaVersion: '1.0'
id: TDS-DEV-005
type: design
title: 补丁回移与紧急修复
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-DEV-009
references:
- docs/planning/branch-decisions.md
---

# TDS-DEV-005 · 补丁回移与紧急修复

## AC-TR-DEV-009-01 的实现

从目标分支建立短分支，核对来源、需求、独立矩阵和回滚计划。冲突时停止并人工复核，未批准不得发布。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
