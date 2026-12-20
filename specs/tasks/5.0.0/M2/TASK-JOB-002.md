---
schemaVersion: '1.0'
id: TASK-JOB-002
type: task
title: 三入口等价
domain: JOB
revision: 1
status: IN_PROGRESS
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.2
requirements:
- FR-JOB-002
designs:
- TDS-JOB-002
dependsOn:
- TASK-JOB-001
- TASK-JOB-003
criteria:
- AC-FR-JOB-002-01
- AC-FR-JOB-002-02
components:
- sdk
- core
- dev/spark/JobChecks.java
- dev/spark/check-orders.sh
- api
- common
verification:
- integration
---

# TASK-JOB-002 · 三入口等价

## 交付目标

统一执行内核。落实三入口等价，起始检查范围为 `api`。旧命令、JSON 解码和 Builder 映射到同一不可变模型，记录字段来源并保留数组顺序。

## 实施边界

在隔离环境准备同一订单行集和空白隔离目标。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。同作用域冲突在绑定前定位，旧覆盖语义先走兼容检查。不改变无关通路的兼容语义。

## 验收与交付

1. 分别由 SQL、JSON、Builder 提交，核对规范化计划与最终键值集合一致。
2. 某入口传递类型错误的选项，核对在写入前指出参数路径和要求类型。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
