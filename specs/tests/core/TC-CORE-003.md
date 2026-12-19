---
schemaVersion: '1.0'
id: TC-CORE-003
type: test
title: 参数与逻辑数据源 · 主路径
domain: CORE
revision: 1
status: ACTIVE
verifies:
- AC-FR-CORE-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CORE-003 · 参数与逻辑数据源 · 主路径

## 准备

逻辑连接、运行参数和凭据引用。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 绑定类型化窗口并查看报告，记录调用、退出状态和实际输出。
2. 断言：来源可定位且无凭据明文或二次替换。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
