---
schemaVersion: '1.0'
id: TC-JOB-001
type: test
title: 任务协议版本 · 主路径
domain: JOB
revision: 1
status: ACTIVE
verifies:
- AC-FR-JOB-001-01
method: unit
environments:
- host
targetVersion: 5.0.0
---

# TC-JOB-001 · 任务协议版本 · 主路径

## 准备

含两个有序字段及逻辑数据源的 JobSpec。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 按协议序列化再加载，记录调用、退出状态和实际输出。
2. 断言：数组有序且布尔和数值不变，没有运行句柄。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
