---
schemaVersion: '1.0'
id: TC-BUILD-002
type: test
title: 父工程解析 · 边界
domain: BUILD
revision: 1
status: ACTIVE
verifies:
- AC-TR-BUILD-001-02
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-BUILD-002 · 父工程解析 · 边界

## 准备

空 Maven 本地仓库和全新检出。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 改用第二个全空的隔离缓存重建，记录调用、退出状态和实际输出。
2. 断言：仍能从检出与声明仓库构建。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
