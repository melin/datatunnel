---
schemaVersion: '1.0'
id: TC-TEST-007
type: test
title: 无 Python 解压
domain: TEST
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-TEST-004-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-TEST-007 · 无 Python 解压

## A06 前置

无解释器的构建环境和无源码、缓存的独立运行环境。

## 步骤

双线构建、校验、解压并回放轻命令、插件列表、SQL 和 H2，注入一次缺包。

## 断言与证据

四组合均来自对应同一产物，全程无 Python 调用，缺包或任一失败阻止合并。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
