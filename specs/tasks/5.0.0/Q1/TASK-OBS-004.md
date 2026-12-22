---
schemaVersion: '1.0'
id: TASK-OBS-004
type: task
title: 同会话指标与临时视图隔离
domain: OBS
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-OBS-001
designs:
- TDS-CORE-001
- TDS-TEST-001
criteria:
- AC-FR-OBS-001-01
- AC-FR-OBS-001-02
dependsOn:
- TASK-OBS-001
- TASK-OBS-002
workPackage: Q1.2
milestone: Q1
components:
- core
- common
- dev/risks
- dev/spark
verification:
- integration
completion:
  commit: d8ee846feca4da62b5a111a8b0b500c58db9ffe5
  report: specs/reports/5.0.0/Q1/TASK-OBS-004.md
  expected: 并发隔离，保留未知提交量，异常无残留
  actual: 四组合串并行、未知量和失败清理通过
---

# TASK-OBS-004 · 同会话指标与临时视图隔离

## 交付与验收

用原 Metrics 入口复现 BUG-OBS-001/002。在原 SQL 入口按执行隔离观察值，保留未知提交量，检查视图生命周期，串行和并行分别验证 3 与 11 行。按 TC-OBS-001/002 验证两条 Spark 线，不增加额外读取或更改写入保障。
