---
schemaVersion: '1.0'
id: TC-SPARK-006
type: test
title: JDBC 异常签名适配 · 边界
domain: SPARK
revision: 1
status: ACTIVE
verifies:
- AC-TR-SPARK-003-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SPARK-006 · JDBC 异常签名适配 · 边界

## 准备

Kingbase 方言及约束冲突样例。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 模拟不可重试的约束异常，记录调用、退出状态和实际输出。
2. 断言：不会归类为瞬时网络错误。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
