---
schemaVersion: '1.0'
id: TDS-DOC-006
type: design
title: 可验证示例
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-006
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-006 · 可验证示例

## AC-TR-DOC-006-01 的实现

用实际 Spark 解析器检查示例，本地 Log 与 H2 核对结果，外部示例分级。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
