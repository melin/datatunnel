---
schemaVersion: '1.0'
id: TC-JDBC-003
type: test
title: JDBC 查询与范围分片 · 主路径
domain: JDBC
revision: 1
status: ACTIVE
verifies:
- AC-FR-JDBC-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JDBC-003 · JDBC 查询与范围分片 · 主路径

## 准备

包含断层、边界和 NULL 的整型分片列。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 执行带条件的并行读取并与单连接比较，记录调用、退出状态和实际输出。
2. 断言：记录集合无遗漏和重复，业务谓词独立生效。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
