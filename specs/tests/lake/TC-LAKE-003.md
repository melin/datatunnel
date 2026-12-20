---
schemaVersion: '1.0'
id: TC-LAKE-003
type: test
title: Iceberg 批量通路 · 主路径
domain: LAKE
revision: 1
status: ACTIVE
verifies:
- AC-FR-LAKE-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-LAKE-003 · Iceberg 批量通路 · 主路径

## 准备

PostgreSQL 样本及隔离 Catalog。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 写入 Iceberg 并按限定名回读，记录调用、退出状态和实际输出。
2. 断言：核对值及分区，Kafka 插件不作为前提。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
