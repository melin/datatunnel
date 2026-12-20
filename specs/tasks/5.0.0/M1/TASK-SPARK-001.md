---
schemaVersion: '1.0'
id: TASK-SPARK-001
type: task
title: ParserInterface 版本隔离
domain: SPARK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.2
requirements:
- TR-SPARK-001
designs:
- TDS-SPARK-001
dependsOn:
- TASK-BUILD-003
criteria:
- AC-TR-SPARK-001-01
- AC-TR-SPARK-001-02
components:
- core
- common
verification:
- build
completion:
  commit: 401c29405b2484ac37375519ffc7da23e5af7802
  report: specs/reports/5.0.0/M1/TASK-SPARK-001.md
  expected: 双线按版本装配解析器并拒绝错配
  actual: 历史四例均通过，4.1 独立装载旧版 ANTLR，反向版本被拒绝
---

# TASK-SPARK-001 · ParserInterface 版本隔离

## 交付目标

隔离运行版本。落实ParserInterface 版本隔离，起始检查范围为 `core`。稳定接口保留在 adapter-api，版本实现隔离 ParserInterface、命令、方言异常、Catalog 和监听器。

## 实施边界

在隔离环境准备3.5 与 4.1 解析器接口。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。运行包只带一个适配器，错误分类与行列定位跨版本对照。不改变无关通路的兼容语义。

## 验收与交付

1. 分别编译版本桥接实现，核对仅目标接口包含对应方法时覆写 parseRoutineParam。
2. 在 3.5 组合加载 4.1 桥接，核对检测不匹配而不进入作业。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
