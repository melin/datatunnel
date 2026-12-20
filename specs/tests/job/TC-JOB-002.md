---
schemaVersion: '1.0'
id: TC-JOB-002
type: test
title: 任务协议版本 · 边界
domain: JOB
revision: 1
status: ACTIVE
verifies:
- AC-FR-JOB-001-02
method: unit
environments:
- host
targetVersion: 5.0.0
---

# TC-JOB-002 · 任务协议版本 · 边界

## 准备

含两个有序字段及逻辑数据源的 JobSpec。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 输入未知协议主版本，记录调用、退出状态和实际输出。
2. 断言：报告实际版本和支持范围。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
