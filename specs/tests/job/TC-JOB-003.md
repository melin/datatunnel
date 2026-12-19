---
schemaVersion: '1.0'
id: TC-JOB-003
type: test
title: 三入口等价 · 主路径
domain: JOB
revision: 1
status: ACTIVE
verifies:
- AC-FR-JOB-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-JOB-003 · 三入口等价 · 主路径

## 准备

同一订单行集和空白隔离目标。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 分别由 SQL、JSON、Builder 提交，记录调用、退出状态和实际输出。
2. 断言：规范化计划与最终键值集合一致。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
