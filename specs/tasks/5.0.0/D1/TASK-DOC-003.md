---
schemaVersion: '1.0'
id: TASK-DOC-003
type: task
title: 作业与语法手册
domain: DOC
revision: 1
targetVersion: 5.0.0
status: IN_PROGRESS
size: M
requirements:
- TR-DOC-003
designs:
- TDS-DOC-003
criteria:
- AC-TR-DOC-003-01
dependsOn: []
workPackage: D1.3
milestone: D1
components:
- docs/sql
- docs/user-guide
- docs/development
- docs/reference
verification:
- unit
---

# TASK-DOC-003 · 作业与语法手册

## 交付

按解析器和执行边界拆分语法、运维、开发与参考页。

## 验收

分开说明两类 SQL、JSON、CLI 和 SDK。不能把预检当作执行。保留测试报告，远程操作单独核验。
