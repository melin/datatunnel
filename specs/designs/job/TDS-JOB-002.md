---
schemaVersion: '1.0'
id: TDS-JOB-002
type: design
title: 三入口规范化
domain: JOB
revision: 1
status: REVIEWING
requirements:
- FR-JOB-002
- FR-JOB-003
targetVersion: 5.0.0
references:
- docs/planning/07-sql-dsl.md
---

# TDS-JOB-002 · 三入口规范化

## 设计边界

依据 [既有设计](../../../docs/planning/07-sql-dsl.md)。旧命令、JSON 解码和 Builder 映射到同一不可变模型，记录字段来源并保留数组顺序。

## 状态与失败

同作用域冲突在绑定前定位，旧覆盖语义先走兼容检查。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-JOB-002 · 分别由 SQL、JSON、Builder 提交，核对规范化计划与最终键值集合一致。某入口传递类型错误的选项时，在写入前指出参数路径和要求类型。
- FR-JOB-003 · 规范化任务配置，核对三个作用域独立保存且 jobId 位于顶层。新语法同作用域存在冲突参数时，指出冲突字段及来源。
