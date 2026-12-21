---
schemaVersion: '1.0'
id: TASK-DOC-001
type: task
title: 首页与历史迁移
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-001
designs:
- TDS-DOC-001
criteria:
- AC-TR-DOC-001-01
dependsOn: []
workPackage: D1.1
milestone: D1
components:
- README.md
- docs
- dev/compat
verification:
- unit
completion:
  commit: 5400492d6fe7b431ba5470423f88171d4b451751
  report: specs/reports/5.0.0/D1/TASK-DOC-001.md
  expected: 首页导航到当前版本，历史声明和回放不变
  actual: 兼容声明前后均为 66 对，10 条 SQL 与预期逐项不变。兼容测试 5 项通过，旧入口已移除。
---

# TASK-DOC-001 · 首页与历史迁移

## 交付

固定旧声明及语料来源，重建首页、门户和架构图，移除 doc 与根构建页。

## 验收

首页导航到当前版本，历史声明和回放不变。不保留旧版用户入口。保留测试报告，远程操作单独核验。
