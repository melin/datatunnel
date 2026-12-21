---
schemaVersion: '1.0'
id: TASK-DOC-002
type: task
title: 构建与安装
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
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
completion:
  commit: 29e9d439fb3f08ec90359e85e0f8c16f9f5302e7
  report: specs/reports/5.0.0/D1/TASK-DOC-002.md
  expected: 可分线构建、校验并安装
  actual: 两条线使用 JDK 17 清洁构建，校验、安装、诊断与离线演练均通过。无跨线混装。
---

# TASK-DOC-002 · 构建与安装

## 交付

按 Wrapper 和发行脚本区分本地、集群、离线依赖及校验路径。

## 验收

可分线构建、校验并安装。禁止混用 Scala 包或宣称已发布。保留测试报告，远程操作单独核验。
