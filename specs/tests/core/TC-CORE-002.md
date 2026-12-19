---
schemaVersion: '1.0'
id: TC-CORE-002
type: test
title: 运行身份隔离 · 边界
domain: CORE
revision: 1
status: ACTIVE
verifies:
- AC-FR-CORE-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CORE-002 · 运行身份隔离 · 边界

## 准备

同一逻辑作业的两次执行。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 取消其中一次运行，记录调用、退出状态和实际输出。
2. 断言：另一运行的临时视图、许可和事件不受污染。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
