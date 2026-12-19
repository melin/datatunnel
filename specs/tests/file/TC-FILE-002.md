---
schemaVersion: '1.0'
id: TC-FILE-002
type: test
title: 文件格式与路径 · 边界
domain: FILE
revision: 1
status: ACTIVE
verifies:
- AC-FR-FILE-001-02
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-FILE-002 · 文件格式与路径 · 边界

## 准备

HDFS 和 S3 隔离目录及相同订单样本。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 选择未支持的存储格式组合，记录调用、退出状态和实际输出。
2. 断言：拒绝执行且不留下成功标记。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
