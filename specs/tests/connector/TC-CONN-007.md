---
schemaVersion: '1.0'
id: TC-CONN-007
type: test
title: 旧 SPI 过渡适配 · 主路径
domain: CONN
revision: 1
status: ACTIVE
verifies:
- AC-TR-CONN-002-01
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-CONN-007 · 旧 SPI 过渡适配 · 主路径

## 准备

旧版 Bee 源和仅写插件。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 用目标 Scala 重新构建并加载，记录调用、退出状态和实际输出。
2. 断言：历史标识正确分方向解析。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
