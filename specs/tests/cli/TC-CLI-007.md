---
schemaVersion: '1.0'
id: TC-CLI-007
type: test
title: 调度差分
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-006-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-007 · 调度差分

## A08 前置

旧 CLI 夹具、相同输入和独立数据库，含 Unicode、空格、错误配置与提交中断。

## 步骤

对照所有历史子命令、标准流、inputDigest、报告、退出码及表内容。

## 断言与证据

除白名单易变标识外相同，覆盖 0/2/3/4/5，轻命令无会话，未知提交仅尝试一次。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
