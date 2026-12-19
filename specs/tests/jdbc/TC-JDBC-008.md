---
schemaVersion: '1.0'
id: TC-JDBC-008
type: test
title: MySQL 批量写入 · 边界
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-003-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-008 · MySQL 批量写入 · 边界

## 准备

主键表含冲突键、引号及 Unicode 数据。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 要求纯 APPEND 但实现只支持 REPLACE，记录调用、退出状态和实际输出。
2. 断言：禁止自动替换原行。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
