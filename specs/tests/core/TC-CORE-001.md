---
schemaVersion: '1.0'
id: TC-CORE-001
type: test
title: 运行身份隔离 · 主路径
domain: CORE
revision: 1
status: ACTIVE
verifies:
- AC-FR-CORE-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CORE-001 · 运行身份隔离 · 主路径

## 准备

同一逻辑作业的两次执行。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 对其中一个表执行第二次尝试，记录调用、退出状态和实际输出。
2. 断言：Job 和单元稳定，Run 区分两次，Attempt 递增。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
