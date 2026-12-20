---
schemaVersion: '1.0'
id: TC-DISTCP-001
type: test
title: 文件复制兼容 · 主路径
domain: DISTCP
revision: 1
status: ACTIVE
verifies:
- AC-FR-DISTCP-001-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-DISTCP-001 · 文件复制兼容 · 主路径

## 准备

临时源树包含普通文件与排除项。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 按排除规则执行无删除复制并开启限速，记录调用、退出状态和实际输出。
2. 断言：目标清单及内容一致，记录实际限速范围。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
