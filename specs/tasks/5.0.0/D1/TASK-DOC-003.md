---
schemaVersion: '1.0'
id: TASK-DOC-003
type: task
title: 作业与语法手册
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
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
completion:
  commit: 626289a2535b9bbacbca9daf4de107b0cdd0ac0f
  report: specs/reports/5.0.0/D1/TASK-DOC-003.md
  expected: 分开说明两类 SQL、JSON、CLI 和 SDK
  actual: 检查用户指南与命令页，四环境解析及自包含查询通过。已记录 CTE 限制，未将集群部署列为已验证。
---

# TASK-DOC-003 · 作业与语法手册

## 交付

按解析器和执行边界拆分语法、运维、开发与参考页。

## 验收

分开说明两类 SQL、JSON、CLI 和 SDK。不能把预检当作执行。保留测试报告，远程操作单独核验。
