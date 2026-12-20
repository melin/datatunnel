---
schemaVersion: '1.0'
id: TDS-DEV-004
type: design
title: 统一合并门禁
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-DEV-008
references:
- docs/planning/branch-decisions.md
---

# TDS-DEV-004 · 统一合并门禁

## AC-TR-DEV-008-01 的实现

由常驻工作流计算变更，调用 Spark 与候选可复用工作流。merge-gate 在 always 条件下核对每项结果，主干推送强制完整验证。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
