---
schemaVersion: '1.0'
id: TDS-SQL-003
type: design
title: 历史兼容验证
domain: SQL
revision: 1
status: REVIEWING
requirements:
- NFR-COMPAT-002
- FR-SQL-004
targetVersion: 5.0.0
references:
- docs/planning/07-sql-dsl.md
---

# TDS-SQL-003 · 历史兼容验证

## 设计边界

依据 [既有设计](../../../docs/planning/07-sql-dsl.md)。逐条比较历史计划、数据投影、错误位置和外部副作用，原生 SQL 对比未装扩展的相同 Session。

## 状态与失败

语义变更需显式迁移例外，不能只比较 SQL 文本。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- NFR-COMPAT-002 · 执行普通 SELECT、WITH、DDL 与 DML，核对返回一致行集和目标变化。提交非法原生 SQL时，保留原生错误位置。
- FR-SQL-004 · 执行位置映射及星号分支，核对每列值和列序符合原语义。显式字段数不符且无星号时，拒绝写入并指明映射冲突。
