---
schemaVersion: '1.0'
id: TC-OBS-001
type: test
title: 执行报告 · 主路径
domain: OBS
revision: 1
status: ACTIVE
verifies:
- AC-FR-OBS-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-OBS-001 · 执行报告 · 主路径

## 准备

同一 Session 并发读取两张不同大小的表。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 依次收集运行事件和终态，记录调用、退出状态和实际输出。
2. 断言：每份报告含独立执行标识和可核实的读取指标。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
