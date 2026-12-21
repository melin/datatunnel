---
schemaVersion: '1.0'
id: TC-CLI-010
type: test
title: 本地同步
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-007-03
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-010 · 本地同步

## A15 前置

隔离 H2 源和空目标，含空值与小数。

## 步骤

验证、解释、执行并按主键逐列比较，再制造主键冲突。

## 断言与证据

预检零写入，行数、类型和值一致，冲突明确失败且不重复追加。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
