---
schemaVersion: '1.0'
id: TC-PERF-004
type: test
title: 数据库资源上限 · 边界
domain: PERF
revision: 1
status: ACTIVE
verifies:
- AC-NFR-PERF-002-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-PERF-004 · 数据库资源上限 · 边界

## 准备

两个表并行及重试共享连接上限八。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 取消任务并重开，记录调用、退出状态和实际输出。
2. 断言：旧许可释放，单一 Executor 不独占全局限额。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
