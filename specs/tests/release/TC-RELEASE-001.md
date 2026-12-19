---
schemaVersion: '1.0'
id: TC-RELEASE-001
type: test
title: 三类发行物 · 主路径
domain: RELEASE
revision: 1
status: ACTIVE
verifies:
- AC-TR-RELEASE-001-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
targetVersion: 5.0.0
---

# TC-RELEASE-001 · 三类发行物 · 主路径

## 准备

同一提交构建的两个运行包及插件和 SDK。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 仅使用候选包在干净环境安装与查询，记录调用、退出状态和实际输出。
2. 断言：指纹、许可证、二进制范围和 SDK 坐标完整。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
