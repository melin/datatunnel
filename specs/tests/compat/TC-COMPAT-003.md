---
schemaVersion: '1.0'
id: TC-COMPAT-003
type: test
title: 原生 SQL 委托 · 主路径
domain: COMPAT
revision: 1
status: ACTIVE
verifies:
- AC-NFR-COMPAT-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-COMPAT-003 · 原生 SQL 委托 · 主路径

## 准备

同 Spark 版本有无扩展的两个 Session。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 执行普通 SELECT、WITH、DDL 与 DML，记录调用、退出状态和实际输出。
2. 断言：返回一致行集和目标变化。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
