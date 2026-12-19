---
schemaVersion: '1.0'
id: TC-PERF-001
type: test
title: 规划与传输基准 · 主路径
domain: PERF
revision: 1
status: ACTIVE
verifies:
- AC-NFR-PERF-001-01
method: benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-PERF-001 · 规划与传输基准 · 主路径

## 准备

固定种子的百万行窄表及倾斜宽表。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 在同一资源和保证下重复运行，记录调用、退出状态和实际输出。
2. 断言：记录规划 SQL、连接峰值、P95、吞吐及行集，区分冷热缓存。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
