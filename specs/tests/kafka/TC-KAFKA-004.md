---
schemaVersion: '1.0'
id: TC-KAFKA-004
type: test
title: 微批重放边界 · 边界
domain: KAFKA
revision: 1
status: ACTIVE
verifies:
- AC-FR-KAFKA-002-02
method: fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-KAFKA-004 · 微批重放边界 · 边界

## 准备

同批含相同键两个值的普通消息。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 请求未认证的一次提交保证，记录调用、退出状态和实际输出。
2. 断言：执行前拒绝，保留原 checkpoint。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
