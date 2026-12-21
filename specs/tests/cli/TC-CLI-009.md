---
schemaVersion: '1.0'
id: TC-CLI-009
type: test
title: 驱动诊断
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-007-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-009 · 驱动诊断

## A14 前置

外置 JDBC 驱动依次缺失、重复、校验错误和正确。

## 步骤

执行默认与指定连接器的 doctor 并检查网络。

## 断言与证据

可选缺失告警，指定缺失、冲突或锁不符报错，正常可用，不连库也不下载。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
