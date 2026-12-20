---
schemaVersion: '1.0'
id: TC-SPARK-003
type: test
title: 命令与 Catalog 适配 · 主路径
domain: SPARK
revision: 1
status: ACTIVE
verifies:
- AC-TR-SPARK-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-SPARK-003 · 命令与 Catalog 适配 · 主路径

## 准备

两个 Catalog 含同名表。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 用限定名执行扩展命令，记录调用、退出状态和实际输出。
2. 断言：读取指定 Catalog 的表且扩展入口不变。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
