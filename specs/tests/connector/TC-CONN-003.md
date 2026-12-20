---
schemaVersion: '1.0'
id: TC-CONN-003
type: test
title: 动态标识注册 · 主路径
domain: CONN
revision: 1
status: ACTIVE
verifies:
- AC-FR-CONN-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CONN-003 · 动态标识注册 · 主路径

## 准备

未进入 DataSourceType 的外部单向插件。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 用主名称和别名分别执行 HELP 与读取，记录调用、退出状态和实际输出。
2. 断言：两次解析同一提供者且不需修改 Core。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
