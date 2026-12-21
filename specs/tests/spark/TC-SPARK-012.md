---
schemaVersion: '1.0'
id: TC-SPARK-012
type: test
title: Standalone
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-SPARK-001-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-SPARK-012 · Standalone

## A19 前置

隔离 Standalone 和外置插件。

## 步骤

在 client 运行并注入一端缺少资源。

## 断言与证据

双端一致时结果可核对，缺失时明确失败。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
