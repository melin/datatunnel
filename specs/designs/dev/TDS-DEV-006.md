---
schemaVersion: '1.0'
id: TDS-DEV-006
type: design
title: Codex 研发授权
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-DEV-010
references:
- docs/planning/branch-decisions.md
---

# TDS-DEV-006 · Codex 研发授权

## AC-TR-DEV-010-01 的实现

AGENTS 与 dt-branch 共同约束执行前检查、自动操作范围及失败恢复。区分一次性汇总授权和未来日常权限。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
