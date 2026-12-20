---
schemaVersion: '1.0'
id: TDS-DOC-003
type: design
title: 作业与语法手册
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-003
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-003 · 作业与语法手册

## AC-TR-DOC-003-01 的实现

按解析器和执行边界拆分语法、运维、开发与参考页。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
