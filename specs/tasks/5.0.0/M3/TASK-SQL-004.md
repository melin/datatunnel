---
schemaVersion: '1.0'
id: TASK-SQL-004
type: task
title: 历史字段映射
domain: SQL
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M3
workPackage: M3.3
requirements:
- FR-SQL-004
designs:
- TDS-SQL-003
dependsOn:
- TASK-SQL-002
criteria:
- AC-FR-SQL-004-01
- AC-FR-SQL-004-02
components:
- core
- common
verification:
- integration
completion:
  commit: facb9b4d21500751a3a665f69afbd08b76b41184
  report: specs/reports/5.0.0/M3/TASK-SQL-004.md
  expected: 执行位置映射及星号分支，核对每列值和列序符合原语义。显式字段数不符且无星号，核对拒绝写入并指明映射冲突
  actual: Replay 十条语料匹配。second_col,first_col 对应 1,A。源或目标使用星号均按给定样例返回 name,id 对应 A,1。显式二对一映射在写入前报告两侧列名
---

# TASK-SQL-004 · 历史字段映射

## 交付目标

迁移语法。落实历史字段映射，起始检查范围为 `core`。逐条比较历史计划、数据投影、错误位置和外部副作用，原生 SQL 对比未装扩展的相同 Session。

## 实施边界

在隔离环境准备两列异名且目标顺序调换的旧 SQL。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。语义变更需显式迁移例外，不能只比较 SQL 文本。不改变无关通路的兼容语义。

## 验收与交付

1. 执行位置映射及星号分支，核对每列值和列序符合原语义。
2. 显式字段数不符且无星号，核对拒绝写入并指明映射冲突。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
