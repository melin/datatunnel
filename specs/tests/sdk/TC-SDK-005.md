---
schemaVersion: '1.0'
id: TC-SDK-005
type: test
title: 外部插件认证 · 主路径
domain: SDK
revision: 1
status: ACTIVE
verifies:
- AC-TR-SDK-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SDK-005 · 外部插件认证 · 主路径

## 准备

空白环境和外部最小 Source 工程。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 独立构建、离线安装并运行读取 TCK，记录调用、退出状态和实际输出。
2. 断言：无需编译 Core，真实读到样本行。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
