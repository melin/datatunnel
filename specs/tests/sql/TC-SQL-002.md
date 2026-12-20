---
schemaVersion: '1.0'
id: TC-SQL-002
type: test
title: 旧语法解析 · 边界
domain: SQL
revision: 1
status: ACTIVE
verifies:
- AC-FR-SQL-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SQL-002 · 旧语法解析 · 边界

## 准备

带注释和嵌套 WITH 的 DATATUNNEL 语句。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 扩展语句中缺少右括号，记录调用、退出状态和实际输出。
2. 断言：报告扩展语法位置，不回退掩盖错误。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
