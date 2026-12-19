---
schemaVersion: '1.0'
id: TC-SPARK-009
type: test
title: 双版本运行矩阵 · 主路径
domain: SPARK
revision: 1
status: ACTIVE
verifies:
- AC-NFR-SPARK-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SPARK-009 · 双版本运行矩阵 · 主路径

## 准备

同一提交生成的两套候选包。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 在各自两个 JDK 组合执行扩展查询和一次同步，记录调用、退出状态和实际输出。
2. 断言：四个环境均产生相同预期键集和构件清单。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
