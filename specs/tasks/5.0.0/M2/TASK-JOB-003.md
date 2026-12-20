---
schemaVersion: '1.0'
id: TASK-JOB-003
type: task
title: 作业参数作用域
domain: JOB
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.2
requirements:
- FR-JOB-003
designs:
- TDS-JOB-002
dependsOn:
- TASK-JOB-001
criteria:
- AC-FR-JOB-003-01
- AC-FR-JOB-003-02
components:
- sdk
- api
- common
verification:
- unit
completion:
  commit: 53383cd963117f856570dcb3f8d4a10490833a53
  report: specs/reports/5.0.0/M2/TASK-JOB-003.md
  expected: 规范化任务配置，核对三个作用域独立保存且 jobId 位于顶层。新语法同作用域存在冲突参数，核对指出冲突字段及来源
  actual: 作业重试 2、源并发 4、目标批次 500 各自独立。重复 JSON 与 Builder 字段被拒绝并指示来源
---

# TASK-JOB-003 · 作业参数作用域

## 交付目标

统一执行内核。落实作业参数作用域，起始检查范围为 `api`。旧命令、JSON 解码和 Builder 映射到同一不可变模型，记录字段来源并保留数组顺序。

## 实施边界

在隔离环境准备作业重试、源并发和目标批次同时设置。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。同作用域冲突在绑定前定位，旧覆盖语义先走兼容检查。不改变无关通路的兼容语义。

## 验收与交付

1. 规范化任务配置，核对三个作用域独立保存且 jobId 位于顶层。
2. 新语法同作用域存在冲突参数，核对指出冲突字段及来源。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
