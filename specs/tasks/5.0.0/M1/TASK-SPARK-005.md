---
schemaVersion: '1.0'
id: TASK-SPARK-005
type: task
title: 双版本运行矩阵
domain: SPARK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.3
requirements:
- NFR-SPARK-001
designs:
- TDS-SPARK-002
dependsOn:
- TASK-SPARK-002
- TASK-SPARK-003
- TASK-SPARK-004
- TASK-COMPAT-001
criteria:
- AC-NFR-SPARK-001-01
- AC-NFR-SPARK-001-02
components:
- core
- common
verification:
- integration
completion:
  commit: 8d499b0c51312a541ce85f575d27dcad9b18d009
  report: specs/reports/5.0.0/M1/TASK-SPARK-005.md
  expected: 两条线分别构建一次，四个运行组合结果一致，缺项失败
  actual: 双线四个运行组合均通过核心冒烟与缺项检查。SQL 回放、HELP 五列、三个导出值、错误限定名、重试读取 3 和并发读取 11、DistCp 键 1/2/3 全部符合预期
---

# TASK-SPARK-005 · 双版本运行矩阵

## 交付目标

隔离运行版本。落实双版本运行矩阵，起始检查范围为 `core`。每个 Profile 构建一次，在对应两个 JDK 装载同一构件并执行扩展查询。

## 实施边界

在隔离环境准备同一提交生成的两套候选包。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。记录 driver 和 executor 的构件标识，缺环境不能借用其他组合结果。不改变无关通路的兼容语义。

## 验收与交付

1. 在各自两个 JDK 组合执行扩展查询和一次同步，核对四个环境均产生相同预期键集和构件清单。
2. 遗漏任一组合，核对核心认证保持未完成。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
