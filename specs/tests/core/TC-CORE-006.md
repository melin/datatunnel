---
schemaVersion: '1.0'
id: TC-CORE-006
type: test
title: Spark 表与调试输出 · 边界
domain: CORE
revision: 1
status: ACTIVE
verifies:
- AC-FR-CORE-003-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CORE-006 · Spark 表与调试输出 · 边界

## 准备

临时 Catalog 表和仅写 Log。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 将 Log 作为读取端，记录调用、退出状态和实际输出。
2. 断言：按方向明确拒绝。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
