---
schemaVersion: '1.0'
id: TASK-DOC-002
type: task
title: 构建与安装
domain: DOC
revision: 1
targetVersion: 5.0.0
status: IN_PROGRESS
size: M
requirements:
- TR-DOC-002
designs:
- TDS-DOC-002
criteria:
- AC-TR-DOC-002-01
dependsOn: []
workPackage: D1.2
milestone: D1
components:
- docs/getting-started
- docs/deployment
verification:
- unit
---

# TASK-DOC-002 · 构建与安装

## 交付

按 Wrapper 和发行脚本区分本地、集群、离线依赖及校验路径。

## 验收

可分线构建、校验并安装。禁止混用 Scala 包或宣称已发布。保留测试报告，远程操作单独核验。
