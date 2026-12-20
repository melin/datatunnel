---
schemaVersion: '1.0'
id: TC-LAKE-001
type: test
title: Paimon 批量通路 · 主路径
domain: LAKE
revision: 1
status: ACTIVE
verifies:
- AC-FR-LAKE-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-LAKE-001 · Paimon 批量通路 · 主路径

## 准备

MySQL 样本含主键、金额和时间戳。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 写入隔离 Paimon 表再经 Spark 回写 JDBC，记录调用、退出状态和实际输出。
2. 断言：往返主键集合与金额精度一致。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
