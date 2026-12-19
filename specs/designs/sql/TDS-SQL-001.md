---
schemaVersion: '1.0'
id: TDS-SQL-001
type: design
title: 语法分派
domain: SQL
revision: 1
status: REVIEWING
requirements:
- FR-SQL-001
- FR-SQL-002
targetVersion: 5.0.0
references:
- docs/planning/07-sql-dsl.md
---

# TDS-SQL-001 · 语法分派

## 设计边界

依据 [既有设计](../../../docs/planning/07-sql-dsl.md)。ANTLR4 处理外层命令，保留 token 原始位置；识别历史 CTE 后委托 Spark 解析查询。

## 状态与失败

区分普通 WITH 和扩展前缀，避免捕获全部语法异常后错误回退。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-SQL-001 · 解析并执行旧 SOURCE 与 SINK，核对等价投影及错误位置与语料一致。扩展语句中缺少右括号时，报告扩展语法位置，不回退掩盖错误。
- FR-SQL-002 · 执行历史 TRANSFORM，核对返回过滤结果且不叠加自动列映射。缺少源视图名称时，写目标前给出兼容诊断。
