---
schemaVersion: '1.0'
id: TC-SPARK-002
type: test
title: ParserInterface 版本隔离 · 边界
domain: SPARK
revision: 1
status: ACTIVE
verifies:
- AC-TR-SPARK-001-02
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-SPARK-002 · ParserInterface 版本隔离 · 边界

## 准备

3.5 与 4.1 解析器接口。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 在 3.5 组合加载 4.1 桥接，记录调用、退出状态和实际输出。
2. 断言：检测不匹配而不进入作业。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
