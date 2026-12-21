---
schemaVersion: '1.0'
id: TDS-DOC-004
type: design
title: 连接器指南
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-004
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-004 · 连接器指南

## AC-TR-DOC-004-01 的实现

合并同名方向，保留别名页，显式列出冲突与缺包。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
