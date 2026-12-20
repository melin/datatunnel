---
schemaVersion: '1.0'
id: TC-JOB-005
type: test
title: 作业参数作用域 · 主路径
domain: JOB
revision: 1
status: ACTIVE
verifies:
- AC-FR-JOB-003-01
method: unit
environments:
- host
targetVersion: 5.0.0
---

# TC-JOB-005 · 作业参数作用域 · 主路径

## 准备

作业重试、源并发和目标批次同时设置。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 规范化任务配置，记录调用、退出状态和实际输出。
2. 断言：三个作用域独立保存且 jobId 位于顶层。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
