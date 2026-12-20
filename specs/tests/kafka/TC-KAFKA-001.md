---
schemaVersion: '1.0'
id: TC-KAFKA-001
type: test
title: 普通消息流停止 · 主路径
domain: KAFKA
revision: 1
status: ACTIVE
verifies:
- AC-FR-KAFKA-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-KAFKA-001 · 普通消息流停止 · 主路径

## 准备

独立 topic、隔离 checkpoint 和 JSON 样本。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 启动后等一批完成并主动停止，记录调用、退出状态和实际输出。
2. 断言：停止原因为正常且无空对象异常。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
