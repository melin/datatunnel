---
schemaVersion: '1.0'
id: TC-SPARK-001
type: test
title: ParserInterface 版本隔离 · 主路径
domain: SPARK
revision: 1
status: ACTIVE
verifies:
- AC-TR-SPARK-001-01
method: build
environments:
- host
targetVersion: 5.0.0
---

# TC-SPARK-001 · ParserInterface 版本隔离 · 主路径

## 准备

3.5 与 4.1 解析器接口。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 分别编译版本桥接实现，记录调用、退出状态和实际输出。
2. 断言：仅目标接口包含对应方法时覆写 parseRoutineParam。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
