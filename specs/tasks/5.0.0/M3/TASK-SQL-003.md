---
schemaVersion: '1.0'
id: TASK-SQL-003
type: task
title: 只读预检与计划
domain: SQL
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M3
workPackage: M3.2
requirements:
- FR-SQL-003
designs:
- TDS-SQL-002
dependsOn:
- TASK-CORE-002
- TASK-SQL-001
criteria:
- AC-FR-SQL-003-01
- AC-FR-SQL-003-02
components:
- core
- common
verification:
- integration
completion:
  commit: 8c14f33c855e7856164c17cfec0ae0bbd82f3dd6
  report: specs/reports/5.0.0/M3/TASK-SQL-003.md
  expected: 执行 VALIDATE 和 EXPLAIN，核对报告能力、列差异和计划，目标和位点均未变。插件缺失或无法探测权限，核对缺失插件时报错，未知权限不伪报通过
  actual: BindingChecks 的 VALIDATE 与 EXPLAIN 均报告 FULL、AT_LEAST_ONCE、两列缺失或不可见、权限 UNKNOWN。缺失目标仍不存在，空表零行，位点 81 未改。无驱动时在业务读取前拒绝
---

# TASK-SQL-003 · 只读预检与计划

## 交付目标

迁移语法。落实只读预检与计划，起始检查范围为 `core`。绑定类型化参数、DataSourceProvider 与逻辑引用，再执行静态和环境两级校验。

## 实施边界

在隔离环境准备空白目标及已知位点。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。只读入口禁止建表、写位点与回显密钥，缺插件在业务读取前失败。不改变无关通路的兼容语义。

## 验收与交付

1. 执行 VALIDATE 和 EXPLAIN，核对报告能力、列差异和计划，目标和位点均未变。
2. 插件缺失或无法探测权限，核对缺失插件时报错，未知权限不伪报通过。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
