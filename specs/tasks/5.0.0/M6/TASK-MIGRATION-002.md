---
schemaVersion: '1.0'
id: TASK-MIGRATION-002
type: task
title: 提交边界回退预演
domain: MIGRATION
revision: 1
status: DONE
size: S
targetVersion: 5.0.0
milestone: M6
workPackage: M6.3
requirements:
- TR-MIGRATION-001
designs:
- TDS-MIGRATION-001
dependsOn:
- TASK-MIGRATION-001
criteria:
- AC-TR-MIGRATION-001-01
- AC-TR-MIGRATION-001-02
components:
- docs/planning
verification:
- end-to-end
completion:
  commit: d59fd4ef2c29954c23cf494cc80fdba34266e45d
  report: specs/reports/5.0.0/M6/TASK-MIGRATION-002.md
  expected: 按范围核对键集、状态与提交凭证，未知实例不能自动重启。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围
  actual: 四份记录均区分未发布与已确认。部分写入、回执缺失、键值变更、上批损坏以及实例未知均冻结
---

# TASK-MIGRATION-002 · 提交边界回退预演

## 交付目标

分别模拟未发布、已发布和回执丢失。检查恢复时仅有一个写入实例。

## 验收与交付

按范围核对键集、状态与提交凭证，未知实例不能自动重启。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。
