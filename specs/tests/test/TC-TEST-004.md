---
schemaVersion: '1.0'
id: TC-TEST-004
type: test
title: 文件与覆盖基准 · 边界
domain: TEST
revision: 1
status: ACTIVE
verifies:
- AC-TR-TEST-002-02
method: benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-TEST-004 · 文件与覆盖基准 · 边界

## 准备

同一文件树、固定旧表和预期校验和。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 减少一份目标文件，记录调用、退出状态和实际输出。
2. 断言：正确性校验失败且该结果不作性能基线。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
