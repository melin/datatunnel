---
schemaVersion: '1.0'
id: TC-SQL-001
type: test
title: 旧语法解析 · 主路径
domain: SQL
revision: 1
status: ACTIVE
verifies:
- AC-FR-SQL-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SQL-001 · 旧语法解析 · 主路径

## 准备

带注释和嵌套 WITH 的 DATATUNNEL 语句。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 解析并执行旧 SOURCE 与 SINK，记录调用、退出状态和实际输出。
2. 断言：等价投影及错误位置与语料一致。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
