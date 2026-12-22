---
schemaVersion: '1.0'
id: TC-TEST-010
type: test
title: 隔离与清理
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
verifies:
- AC-TR-TEST-006-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-TEST-010 · 隔离与清理

并行运行 PostgreSQL、MySQL、MinIO 的隔离用例，中断其中一组。核对其他组和残留资源、脱敏日志。保留原始结果、执行环境和失败原因。
