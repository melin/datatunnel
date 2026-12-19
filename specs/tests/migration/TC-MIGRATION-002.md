---
schemaVersion: '1.0'
id: TC-MIGRATION-002
type: test
title: 存量任务回退演练 · 边界
domain: MIGRATION
revision: 1
status: ACTIVE
verifies:
- AC-TR-MIGRATION-001-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-MIGRATION-002 · 存量任务回退演练 · 边界

## 准备

隔离的旧环境和新环境使用同一快照。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 目标部分发布且结果未知，记录调用、退出状态和实际输出。
2. 断言：冻结切换并保留现场。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
