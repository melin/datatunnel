---
schemaVersion: '1.0'
id: TASK-OBS-001
type: task
title: 执行报告
domain: OBS
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.3
requirements:
- FR-OBS-001
designs:
- TDS-CORE-001
dependsOn:
- TASK-CORE-001
criteria:
- AC-FR-OBS-001-01
- AC-FR-OBS-001-02
components:
- sdk
- dev/spark/ReportChecks.java
- core
verification:
- integration
completion:
  commit: acbb2d9fd0d00e96188fdb8ab0b698c2cd68999a
  report: specs/reports/5.0.0/M2/TASK-OBS-001.md
  expected: 依次收集运行事件和终态，核对每份报告含独立执行标识和可核实的读取指标。目标未返回已提交行数，核对报告明确未知而非伪造零或空成功
  actual: 四组合独立运行 ID 分别报告 3 和 11，提交量为未知，注入目标失败保留 FAILED 且释放许可
---

# TASK-OBS-001 · 执行报告

## 交付目标

统一执行内核。落实执行报告，起始检查范围为 `core`。Planner 校验能力和资源，Driver 分配运行上下文并传递稳定单元与尝试标识。

## 实施边界

在隔离环境准备同一 Session 并发读取两张不同大小的表。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。清理视图、缓存和连接，失败也产生终态，未确认写入数保持未知。不改变无关通路的兼容语义。

## 验收与交付

1. 依次收集运行事件和终态，核对每份报告含独立执行标识和可核实的读取指标。
2. 目标未返回已提交行数，核对报告明确未知而非伪造零或空成功。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
