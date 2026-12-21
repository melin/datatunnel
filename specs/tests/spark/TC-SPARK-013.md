---
schemaVersion: '1.0'
id: TC-SPARK-013
type: test
title: YARN
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-SPARK-001-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-SPARK-013 · YARN

## A20 前置

独立队列和 Hadoop 配置。

## 步骤

执行 client 任务，测试查询、取消和状态丢失。

## 断言与证据

按能力返回真实状态，不能确认时不报执行成功或重提。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
