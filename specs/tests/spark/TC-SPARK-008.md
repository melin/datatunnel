---
schemaVersion: '1.0'
id: TC-SPARK-008
type: test
title: 监听器版本边界 · 边界
domain: SPARK
revision: 1
status: ACTIVE
verifies:
- AC-TR-SPARK-004-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SPARK-008 · 监听器版本边界 · 边界

## 准备

两个同时执行的 Spark 作业。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 重试同一分片，记录调用、退出状态和实际输出。
2. 断言：不把失败尝试计为两次提交。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
