---
schemaVersion: '1.0'
id: TDS-DOC-007
type: design
title: 文档质量门禁
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-007
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-007 · 文档质量门禁

## AC-TR-DOC-007-01 的实现

在常驻工作流加入静态与负例检查，运行线执行文档回归。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
