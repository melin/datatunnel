---
schemaVersion: '1.0'
id: TC-JDBC-009
type: test
title: PostgreSQL 批量写入 · 主路径
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-004-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-009 · PostgreSQL 批量写入 · 主路径

## 准备

含空串、NULL、换行和精确金额的样本。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 用 COPY 导入隔离表并回读，记录调用、退出状态和实际输出。
2. 断言：行值与源一致且空串区别于 NULL。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
