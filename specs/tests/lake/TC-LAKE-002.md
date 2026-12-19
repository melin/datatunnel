---
schemaVersion: '1.0'
id: TC-LAKE-002
type: test
title: Paimon 批量通路 · 边界
domain: LAKE
revision: 1
status: ACTIVE
verifies:
- AC-FR-LAKE-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-LAKE-002 · Paimon 批量通路 · 边界

## 准备

MySQL 样本含主键、金额和时间戳。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 缺匹配 Paimon Runtime，记录调用、退出状态和实际输出。
2. 断言：写入前指出缺口。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
