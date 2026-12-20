---
schemaVersion: '1.0'
id: TC-CLI-002
type: test
title: CLI 运行与退出状态 · 边界
domain: CLI
revision: 1
status: ACTIVE
verifies:
- AC-FR-CLI-001-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-CLI-002 · CLI 运行与退出状态 · 边界

## 准备

相同 SQL 文件和 JSON 定义。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 参数错误和运行失败分别发生，记录调用、退出状态和实际输出。
2. 断言：返回可区分的非零状态。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
