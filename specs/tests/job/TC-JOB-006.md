---
schemaVersion: '1.0'
id: TC-JOB-006
type: test
title: 作业参数作用域 · 边界
domain: JOB
revision: 1
status: ACTIVE
verifies:
- AC-FR-JOB-003-02
method: unit
environments:
- host
targetVersion: 5.0.0
---

# TC-JOB-006 · 作业参数作用域 · 边界

## 准备

作业重试、源并发和目标批次同时设置。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 新语法同作用域存在冲突参数，记录调用、退出状态和实际输出。
2. 断言：指出冲突字段及来源。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
