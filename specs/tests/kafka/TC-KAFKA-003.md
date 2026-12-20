---
schemaVersion: '1.0'
id: TC-KAFKA-003
type: test
title: 微批重放边界 · 主路径
domain: KAFKA
revision: 1
status: ACTIVE
verifies:
- AC-FR-KAFKA-002-01
method: fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-KAFKA-003 · 微批重放边界 · 主路径

## 准备

同批含相同键两个值的普通消息。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 按已声明的保证重放同批，记录调用、退出状态和实际输出。
2. 断言：实际重复与选值符合声明，未声明顺序时不声称保留最新值。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
