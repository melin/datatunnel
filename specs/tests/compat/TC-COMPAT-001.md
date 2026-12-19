---
schemaVersion: '1.0'
id: TC-COMPAT-001
type: test
title: 字节码与依赖兼容 · 主路径
domain: COMPAT
revision: 1
status: ACTIVE
verifies:
- AC-NFR-COMPAT-001-01
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-COMPAT-001 · 字节码与依赖兼容 · 主路径

## 准备

公共模块、Scala 插件及两套发行依赖。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 扫描最终类路径及实际字节码，记录调用、退出状态和实际输出。
2. 断言：公共模块和存量线兼容 Java 11，主力线兼容 Java 17。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
