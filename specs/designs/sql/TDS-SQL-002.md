---
schemaVersion: '1.0'
id: TDS-SQL-002
type: design
title: 绑定与预检
domain: SQL
revision: 1
status: REVIEWING
requirements:
- FR-SQL-003
- FR-CORE-002
targetVersion: 5.0.0
references:
- docs/planning/07-sql-dsl.md
---

# TDS-SQL-002 · 绑定与预检

## 设计边界

依据 [既有设计](../../../docs/planning/07-sql-dsl.md)。绑定类型化参数、DataSourceProvider 与逻辑引用，再执行静态和环境两级校验。

## 状态与失败

只读入口禁止建表、写位点与回显密钥，缺插件在业务读取前失败。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-SQL-003 · 执行 VALIDATE 和 EXPLAIN，核对报告能力、列差异和计划，目标和位点均未变。插件缺失或无法探测权限时，缺失插件时报错，未知权限不伪报通过。
- FR-CORE-002 · 绑定类型化窗口并查看报告，核对来源可定位且无凭据明文或二次替换。引用不存在的参数时，停止并报告参数路径。
