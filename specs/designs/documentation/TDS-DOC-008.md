---
schemaVersion: '1.0'
id: TDS-DOC-008
type: design
title: 研发文档同步
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-008
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-008 · 研发文档同步

## AC-TR-DOC-008-01 的实现

在 AGENTS、实施和评审技能、完成规范同步维护规则。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
