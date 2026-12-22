---
schemaVersion: '1.0'
id: TC-TEST-012
type: test
title: 故障保护
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
verifies:
- AC-TR-TEST-006-04
method: fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-TEST-012 · 故障保护

按三个故障点逐个执行，故障未命中必须失败。保存旧键集、约束、依赖、尝试次数和回执状态。保留原始结果、执行环境和失败原因。
