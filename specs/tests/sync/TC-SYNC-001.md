---
schemaVersion: '1.0'
id: TC-SYNC-001
type: test
title: 全量同步与历史分表合并 · 主路径
domain: SYNC
revision: 1
status: ACTIVE
verifies:
- AC-FR-SYNC-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SYNC-001 · 全量同步与历史分表合并 · 主路径

## 准备

两个同构订单分表使用正则匹配。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 全量读取并按旧语义合并到单一目标，记录调用、退出状态和实际输出。
2. 断言：两表所有预期行出现且来源列可追溯。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
