---
schemaVersion: '1.0'
id: TC-JDBC-001
type: test
title: Oracle 分片边界 · 主路径
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-001 · Oracle 分片边界 · 主路径

## 准备

相异 ROWID 哈希上下界和四个分片。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 读取全表并对照单连接结果，记录调用、退出状态和实际输出。
2. 断言：使用实际最大值，键集相同且没有重复行。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
