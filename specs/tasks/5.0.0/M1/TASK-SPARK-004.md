---
schemaVersion: '1.0'
id: TASK-SPARK-004
type: task
title: 监听器版本边界
domain: SPARK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.2
requirements:
- TR-SPARK-004
designs:
- TDS-SPARK-001
dependsOn:
- TASK-BUILD-003
criteria:
- AC-TR-SPARK-004-01
- AC-TR-SPARK-004-02
components:
- core
- common
verification:
- integration
completion:
  commit: 401c29405b2484ac37375519ffc7da23e5af7802
  report: specs/reports/5.0.0/M1/TASK-SPARK-004.md
  expected: 并发执行和重试隔离
  actual: 两执行分别读取 3 和 11 行，重试两次尝试一次成功，提交量 UNKNOWN，旧指标 R04 留待 M2.3
---

# TASK-SPARK-004 · 监听器版本边界

## 交付目标

隔离运行版本。落实监听器版本边界，起始检查范围为 `core`。稳定接口保留在 adapter-api，版本实现隔离 ParserInterface、命令、方言异常、Catalog 和监听器。

## 实施边界

在隔离环境准备两个同时执行的 Spark 作业。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。运行包只带一个适配器，错误分类与行列定位跨版本对照。不改变无关通路的兼容语义。

## 验收与交付

1. 捕获 SQL Execution 与 Task 尝试，核对运行与指标按唯一执行标识关联。
2. 重试同一分片，核对不把失败尝试计为两次提交。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
