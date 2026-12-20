---
schemaVersion: '1.0'
id: TC-BUILD-001
type: test
title: 父工程解析 · 主路径
domain: BUILD
revision: 1
status: ACTIVE
verifies:
- AC-TR-BUILD-001-01
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-BUILD-001 · 父工程解析 · 主路径

## 准备

空 Maven 本地仓库和全新检出。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 解析根项目与子模块 effective POM，记录调用、退出状态和实际输出。
2. 断言：父版本和来源一致，保留插件版本清单。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
