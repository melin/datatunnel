---
schemaVersion: '1.0'
id: TC-PERF-002
type: test
title: 规划与传输基准 · 边界
domain: PERF
revision: 1
status: ACTIVE
verifies:
- AC-NFR-PERF-001-02
method: benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-PERF-002 · 规划与传输基准 · 边界

## 准备

固定种子的百万行窄表及倾斜宽表。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 稳定回退超过百分之十，记录调用、退出状态和实际输出。
2. 断言：触发调查并记录差异原因，缺基线不得报告提升。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
