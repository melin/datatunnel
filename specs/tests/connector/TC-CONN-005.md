---
schemaVersion: '1.0'
id: TC-CONN-005
type: test
title: 条件能力校验 · 主路径
domain: CONN
revision: 1
status: ACTIVE
verifies:
- AC-FR-CONN-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CONN-005 · 条件能力校验 · 主路径

## 准备

静态支持 UPSERT 且目标有唯一键。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 请求按唯一键更新，记录调用、退出状态和实际输出。
2. 断言：返回可执行计划并保留键定义。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
