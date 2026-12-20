---
schemaVersion: '1.0'
id: TC-DISTCP-002
type: test
title: 文件复制兼容 · 边界
domain: DISTCP
revision: 1
status: ACTIVE
verifies:
- AC-FR-DISTCP-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-DISTCP-002 · 文件复制兼容 · 边界

## 准备

临时源树包含普通文件与排除项。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 复制中断，记录调用、退出状态和实际输出。
2. 断言：报告未完成文件且不误报整批成功。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
