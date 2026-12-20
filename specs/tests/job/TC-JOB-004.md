---
schemaVersion: '1.0'
id: TC-JOB-004
type: test
title: 三入口等价 · 边界
domain: JOB
revision: 1
status: ACTIVE
verifies:
- AC-FR-JOB-002-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JOB-004 · 三入口等价 · 边界

## 准备

同一订单行集和空白隔离目标。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 某入口传递类型错误的选项，记录调用、退出状态和实际输出。
2. 断言：在写入前指出参数路径和要求类型。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
