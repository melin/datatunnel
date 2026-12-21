---
schemaVersion: '1.0'
id: TC-CLI-008
type: test
title: 文件首跑
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-007-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-008 · 文件首跑

## A09 前置

只读安装和可写临时目录。

## 步骤

执行 doctor 及 sql -f examples/sql/quick-start.sql。

## 断言与证据

不改安装目录，结果含 id=1 和十进制 10.20。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
