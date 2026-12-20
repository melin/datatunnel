---
schemaVersion: '1.0'
id: TC-SDK-002
type: test
title: 纯 Java 模型 · 边界
domain: SDK
revision: 1
status: ACTIVE
verifies:
- AC-NFR-SDK-001-02
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-SDK-002 · 纯 Java 模型 · 边界

## 准备

Java 11 外部示例仅依赖模型。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 移除集群环境变量后再次运行，记录调用、退出状态和实际输出。
2. 断言：仍能离线读取任务和报告。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
