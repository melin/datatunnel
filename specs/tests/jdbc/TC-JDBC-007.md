---
schemaVersion: '1.0'
id: TC-JDBC-007
type: test
title: MySQL 批量写入 · 主路径
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-003-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-007 · MySQL 批量写入 · 主路径

## 准备

主键表含冲突键、引号及 Unicode 数据。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 分别按明确约定的批量与更新语义写入，记录调用、退出状态和实际输出。
2. 断言：核对值和键，LOAD DATA 行为符合声明。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
