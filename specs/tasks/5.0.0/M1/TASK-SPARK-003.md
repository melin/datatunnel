---
schemaVersion: '1.0'
id: TASK-SPARK-003
type: task
title: JDBC 异常签名适配
domain: SPARK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.2
requirements:
- TR-SPARK-003
designs:
- TDS-SPARK-001
dependsOn:
- TASK-BUILD-003
criteria:
- AC-TR-SPARK-003-01
- AC-TR-SPARK-003-02
components:
- core
- common
verification:
- integration
completion:
  commit: 401c29405b2484ac37375519ffc7da23e5af7802
  report: specs/reports/5.0.0/M1/TASK-SPARK-003.md
  expected: 保留异常分类和底层状态
  actual: 两种方言签名均保留 23505 约束及 08006 连接分类，未连接真实 Kingbase
---

# TASK-SPARK-003 · JDBC 异常签名适配

## 交付目标

隔离运行版本。落实JDBC 异常签名适配，起始检查范围为 `core`。稳定接口保留在 adapter-api，版本实现隔离 ParserInterface、命令、方言异常、Catalog 和监听器。

## 实施边界

在隔离环境准备Kingbase 方言及约束冲突样例。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。运行包只带一个适配器，错误分类与行列定位跨版本对照。不改变无关通路的兼容语义。

## 验收与交付

1. 分别触发两参和五参异常分类路径，核对保留 SQLState 和相同错误类别。
2. 模拟不可重试的约束异常，核对不会归类为瞬时网络错误。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
