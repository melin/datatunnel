---
schemaVersion: '1.0'
id: TASK-COMPAT-002
type: task
title: 原生 SQL 委托
domain: COMPAT
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M3
workPackage: M3.3
requirements:
- NFR-COMPAT-002
designs:
- TDS-SQL-003
dependsOn:
- TASK-SQL-001
criteria:
- AC-NFR-COMPAT-002-01
- AC-NFR-COMPAT-002-02
components:
- core
verification:
- integration
completion:
  commit: 08221a9c6b0e15ab8f17a0842307379976d5f792
  report: specs/reports/5.0.0/M3/TASK-COMPAT-002.md
  expected: 执行普通 SELECT、WITH、DDL 与 DML，核对返回一致行集和目标变化。提交非法原生 SQL，核对保留原生错误位置
  actual: NativeChecks 两组独立 Session 的七个场景逐项一致，插入保留两个重复键，覆盖仅余 3,C，DROP 后表不存在，非法 WITH 保留原始错误位置
---

# TASK-COMPAT-002 · 原生 SQL 委托

## 交付目标

迁移语法。落实原生 SQL 委托，起始检查范围为 `core`。逐条比较历史计划、数据投影、错误位置和外部副作用，原生 SQL 对比未装扩展的相同 Session。

## 实施边界

在隔离环境准备同 Spark 版本有无扩展的两个 Session。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。语义变更需显式迁移例外，不能只比较 SQL 文本。不改变无关通路的兼容语义。

## 验收与交付

1. 执行普通 SELECT、WITH、DDL 与 DML，核对返回一致行集和目标变化。
2. 提交非法原生 SQL，核对保留原生错误位置。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
