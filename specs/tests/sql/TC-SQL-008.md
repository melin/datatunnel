---
schemaVersion: '1.0'
id: TC-SQL-008
type: test
title: 历史字段映射 · 边界
domain: SQL
revision: 1
status: ACTIVE
verifies:
- AC-FR-SQL-004-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SQL-008 · 历史字段映射 · 边界

## 准备

两列异名且目标顺序调换的旧 SQL。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 显式字段数不符且无星号，记录调用、退出状态和实际输出。
2. 断言：拒绝写入并指明映射冲突。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
