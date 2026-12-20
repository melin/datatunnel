---
schemaVersion: '1.0'
id: TASK-JOB-001
type: task
title: 任务协议版本
domain: JOB
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.1
requirements:
- FR-JOB-001
designs:
- TDS-JOB-001
dependsOn:
- TASK-SDK-001
criteria:
- AC-FR-JOB-001-01
- AC-FR-JOB-001-02
components:
- sdk
- api
- common
verification:
- unit
completion:
  commit: 602cd83fb8a0a2d5f9b1eaf4d4b102c4d8575ef9
  report: specs/reports/5.0.0/M2/TASK-JOB-001.md
  expected: 按协议序列化再加载，核对数组有序且布尔和数值不变，没有运行句柄。输入未知协议主版本，核对报告实际版本和支持范围
  actual: 有序字段、布尔值、十进制数及逻辑引用保真，拒绝 2.3 并报告支持 1.x
---

# TASK-JOB-001 · 任务协议版本

## 交付目标

统一执行内核。落实任务协议版本，起始检查范围为 `api`。以 Java 11 模型定义 JobSpec、SourceSpec、SinkSpec、Schema 与报告，引用保留未绑定形式。

## 实施边界

在隔离环境准备含两个有序字段及逻辑数据源的 JobSpec。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。禁用运行句柄和 Spark 传递依赖，未知主版本拒绝。不改变无关通路的兼容语义。

## 验收与交付

1. 按协议序列化再加载，核对数组有序且布尔和数值不变，没有运行句柄。
2. 输入未知协议主版本，核对报告实际版本和支持范围。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
