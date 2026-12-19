---
schemaVersion: '1.0'
id: TC-COMPAT-002
type: test
title: 字节码与依赖兼容 · 边界
domain: COMPAT
revision: 1
status: ACTIVE
verifies:
- AC-NFR-COMPAT-001-02
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-COMPAT-002 · 字节码与依赖兼容 · 边界

## 准备

公共模块、Scala 插件及两套发行依赖。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 注入不匹配 Scala 后缀或高版本类，记录调用、退出状态和实际输出。
2. 断言：构建检查报告冲突坐标。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
