---
schemaVersion: '1.0'
id: TC-BUILD-005
type: test
title: 统一 Wrapper 与 BOM · 主路径
domain: BUILD
revision: 1
status: ACTIVE
verifies:
- AC-TR-BUILD-003-01
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-BUILD-005 · 统一 Wrapper 与 BOM · 主路径

## 准备

干净工作区及构建 JDK 17。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 通过 Wrapper 分别选择两条 Profile，记录调用、退出状态和实际输出。
2. 断言：版本来自统一 BOM，构件名称区分目标。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
