---
schemaVersion: '1.0'
id: TC-TEST-003
type: test
title: 文件与覆盖基准 · 主路径
domain: TEST
revision: 1
status: ACTIVE
verifies:
- AC-TR-TEST-002-01
method: benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-TEST-003 · 文件与覆盖基准 · 主路径

## 准备

同一文件树、固定旧表和预期校验和。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 分别复制文件和批量覆盖，记录调用、退出状态和实际输出。
2. 断言：输出清单、耗时和旧新行集可复核。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
