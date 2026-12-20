---
schemaVersion: '1.0'
id: TC-JDBC-006
type: test
title: 方言注册与驱动分发 · 边界
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-TR-JDBC-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-006 · 方言注册与驱动分发 · 边界

## 准备

外置驱动、两个执行节点及带保留字的字段。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 驱动缺失或 Scala 构件冲突，记录调用、退出状态和实际输出。
2. 断言：预检报告缺失组件，不部分启动。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
