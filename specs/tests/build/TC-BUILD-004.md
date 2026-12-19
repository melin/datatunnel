---
schemaVersion: '1.0'
id: TC-BUILD-004
type: test
title: 构建插件基线 · 边界
domain: BUILD
revision: 1
status: ACTIVE
verifies:
- AC-TR-BUILD-002-02
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-BUILD-004 · 构建插件基线 · 边界

## 准备

同时包含 Java 和 Scala 的模块。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 加入格式不合规的临时样本，记录调用、退出状态和实际输出。
2. 断言：检查失败并指明文件，构建不自动重写。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
