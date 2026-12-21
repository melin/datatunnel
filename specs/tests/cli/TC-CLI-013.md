---
schemaVersion: '1.0'
id: TC-CLI-013
type: test
title: 交互控制
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-009-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-013 · 交互控制

## A11 前置

伪终端、重定向输入和含敏感值历史。

## 步骤

回放多行、补全、全部元命令、Ctrl+C、Ctrl+D，并写入超过千条历史。

## 断言与证据

非交互无横幅，取消后可继续，默认不落盘，启用时仅保留最近千条非敏感历史。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
