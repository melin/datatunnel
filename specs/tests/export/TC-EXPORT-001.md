---
schemaVersion: '1.0'
id: TC-EXPORT-001
type: test
title: 导出格式兼容 · 主路径
domain: EXPORT
revision: 1
status: ACTIVE
verifies:
- AC-FR-EXPORT-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-EXPORT-001 · 导出格式兼容 · 主路径

## 准备

固定有序小表及独立输出目录。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 分别执行 CSV、JSON、TXT、XLSX 导出并独立解析，记录调用、退出状态和实际输出。
2. 断言：各格式行数、字段值和表头符合配置。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
