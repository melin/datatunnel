---
schemaVersion: '1.0'
id: TC-EXPORT-002
type: test
title: 导出格式兼容 · 边界
domain: EXPORT
revision: 1
status: ACTIVE
verifies:
- AC-FR-EXPORT-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-EXPORT-002 · 导出格式兼容 · 边界

## 准备

固定有序小表及独立输出目录。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 提供不支持的后缀，记录调用、退出状态和实际输出。
2. 断言：给出格式错误并保留既有文件。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
