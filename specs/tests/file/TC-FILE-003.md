---
schemaVersion: '1.0'
id: TC-FILE-003
type: test
title: 对象存储别名 · 主路径
domain: FILE
revision: 1
status: ACTIVE
verifies:
- AC-FR-FILE-002-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-FILE-003 · 对象存储别名 · 主路径

## 准备

OSS、MinIO 各自隔离桶和相同键名。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 通过别名写入后按同端点读取，记录调用、退出状态和实际输出。
2. 断言：清单一致，配置不串用。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
