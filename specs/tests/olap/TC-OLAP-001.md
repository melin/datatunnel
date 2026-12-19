---
schemaVersion: '1.0'
id: TC-OLAP-001
type: test
title: 分析库专用读写 · 主路径
domain: OLAP
revision: 1
status: ACTIVE
verifies:
- AC-FR-OLAP-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-OLAP-001 · 分析库专用读写 · 主路径

## 准备

Doris 与 StarRocks 各自匹配的插件。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 分别执行批量导入和读取，记录调用、退出状态和实际输出。
2. 断言：按数据库和方向保留各自核对结果。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
