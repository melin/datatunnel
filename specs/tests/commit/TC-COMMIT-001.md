---
schemaVersion: '1.0'
id: TC-COMMIT-001
type: test
title: 首版覆盖保护 · 主路径
domain: COMMIT
revision: 1
status: ACTIVE
verifies:
- AC-FR-COMMIT-002-01
method: fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-COMMIT-001 · 首版覆盖保护 · 主路径

## 准备

目标含一万行旧数据与依赖对象。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 在新数据首分片后中断，记录调用、退出状态和实际输出。
2. 断言：旧表内容与依赖保留，或不安全路径已在首次写前拒绝。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
