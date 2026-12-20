---
schemaVersion: '1.0'
id: TDS-DEV-003
type: design
title: 纯合并提交追溯
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-DEV-007
references:
- docs/planning/branch-decisions.md
---

# TDS-DEV-003 · 纯合并提交追溯

## AC-TR-DEV-007-01 的实现

索引读取 MERGE_HEAD，历史读取父列表。比较树对象和祖先关系，保留完成记录检查。无法证明纯合并时执行常规规则。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
