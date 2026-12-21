---
schemaVersion: '1.0'
id: TC-CONN-010
type: test
title: 类冲突
domain: CONN
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-CONN-003-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CONN-010 · 类冲突

## A13 前置

双 SPI、重复别名、冲突私有库、公共 ABI 冲突和未选插件。

## 步骤

在两端记录实际类来源并执行读写。

## 断言与证据

私有版本互不污染，未选库未加载，别名与公共 ABI 冲突、须进程隔离的组合均拒绝。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
