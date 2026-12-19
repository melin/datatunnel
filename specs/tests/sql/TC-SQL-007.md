---
schemaVersion: '1.0'
id: TC-SQL-007
type: test
title: 历史字段映射 · 主路径
domain: SQL
revision: 1
status: ACTIVE
verifies:
- AC-FR-SQL-004-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SQL-007 · 历史字段映射 · 主路径

## 准备

两列异名且目标顺序调换的旧 SQL。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 执行位置映射及星号分支，记录调用、退出状态和实际输出。
2. 断言：每列值和列序符合原语义。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
