---
schemaVersion: '1.0'
id: TDS-DOC-005
type: design
title: 连接器元数据
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-005
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-005 · 连接器元数据

## AC-TR-DOC-005-01 的实现

读取 SPI 和选项继承链，对照固定构件清单，仅替换标记区。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
