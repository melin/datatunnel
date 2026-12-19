---
schemaVersion: '1.0'
id: TC-JDBC-011
type: test
title: Oracle 与 SQL Server 认证 · 主路径
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-005-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-011 · Oracle 与 SQL Server 认证 · 主路径

## 准备

两类独立目标含保留字和高精度列。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 通过各自方言读写再对照键值，记录调用、退出状态和实际输出。
2. 断言：每一方向单列驱动与结果。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
