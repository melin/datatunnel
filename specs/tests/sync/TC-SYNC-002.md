---
schemaVersion: '1.0'
id: TC-SYNC-002
type: test
title: 全量同步与历史分表合并 · 边界
domain: SYNC
revision: 1
status: ACTIVE
verifies:
- AC-FR-SYNC-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SYNC-002 · 全量同步与历史分表合并 · 边界

## 准备

两个同构订单分表使用正则匹配。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 没有匹配表，记录调用、退出状态和实际输出。
2. 断言：报空匹配，禁止把目标误清空。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
