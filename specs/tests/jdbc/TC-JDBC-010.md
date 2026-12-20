---
schemaVersion: '1.0'
id: TC-JDBC-010
type: test
title: PostgreSQL 批量写入 · 边界
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-004-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-010 · PostgreSQL 批量写入 · 边界

## 准备

含空串、NULL、换行和精确金额的样本。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 某批字段超出目标精度，记录调用、退出状态和实际输出。
2. 断言：报告失败范围，不把部分结果标成功。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
