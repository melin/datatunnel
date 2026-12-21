---
schemaVersion: '1.0'
id: TASK-DOC-012
type: task
title: 独立手册工程化
domain: DOC
revision: 1
targetVersion: 5.0.0
status: IN_REVIEW
size: M
requirements:
- TR-DOC-011
designs:
- TDS-DOC-011
criteria:
- AC-TR-DOC-011-01
- AC-TR-DOC-011-02
- AC-TR-DOC-011-03
- AC-TR-DOC-011-04
- AC-TR-DOC-011-05
- AC-TR-DOC-011-06
dependsOn: []
workPackage: D3.1
milestone: D3
components:
- dev/docs
- .github/workflows
verification:
- unit
---

# TASK-DOC-012 · 独立手册工程化

## 交付

先完成网站只读检查和构建，再接入增量同步、草稿生成与归档。涉及两个仓库，报告分别记录提交和回退方法。

## 验收

运行 TC-DOC-012，区分静态检查、真实浏览器、远端工作流和部署。保留未授权环境的缺口。
