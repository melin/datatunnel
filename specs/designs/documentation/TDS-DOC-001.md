---
schemaVersion: '1.0'
id: TDS-DOC-001
type: design
title: 首页与历史迁移
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-001
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-001 · 首页与历史迁移

## AC-TR-DOC-001-01 的实现

固定旧声明及语料来源，重建首页、门户和架构图，移除 doc 与根构建页。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
