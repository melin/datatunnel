---
schemaVersion: '1.0'
id: TC-REC-002
type: test
title: 未知提交禁止盲重试 · 边界
domain: REC
revision: 1
status: ACTIVE
verifies:
- AC-NFR-REC-001-02
method: fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-REC-002 · 未知提交禁止盲重试 · 边界

## 准备

非幂等写入已发送且回执丢失。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 读取中断或 Executor 重试，记录调用、退出状态和实际输出。
2. 断言：缺失输入不能当空表，尝试行数不重复累计为提交。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
