---
schemaVersion: '1.0'
id: TC-OLAP-002
type: test
title: 分析库专用读写 · 边界
domain: OLAP
revision: 1
status: ACTIVE
verifies:
- AC-FR-OLAP-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-OLAP-002 · 分析库专用读写 · 边界

## 准备

Doris 与 StarRocks 各自匹配的插件。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 一端导入报告失败，记录调用、退出状态和实际输出。
2. 断言：仅失败组合阻断且不得借另一端认证。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
