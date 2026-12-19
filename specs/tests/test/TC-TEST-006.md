---
schemaVersion: '1.0'
id: TC-TEST-006
type: test
title: CI 隔离运行 · 边界
domain: TEST
revision: 1
status: ACTIVE
verifies:
- AC-TR-TEST-003-02
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-TEST-006 · CI 隔离运行 · 边界

## 准备

两个独立工作目录。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 其中一个构建命令失败，记录调用、退出状态和实际输出。
2. 断言：流水线返回失败并保留该组合日志。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
