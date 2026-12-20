---
schemaVersion: '1.0'
id: TASK-DEV-006
type: task
title: 限制可选连接器延期的研发范围
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: S
components:
- tools/requirements
verification:
- unit
requirements:
- TR-DEV-001
designs:
- TDS-DEV-001
criteria:
- AC-TR-DEV-001-01
dependsOn: []
workPackage: DEV.1
milestone: DEV
completion:
  commit: 9c66d10006dd13cc01beacf317f53cd25c4bbede
  report: specs/reports/governance/TASK-DEV-006.md
  expected: 允许独立研发且保留验收阻断
  actual: 28 项通过，两项仍阻断，发布检查退出 3
---

# TASK-DEV-006 · 限制可选连接器延期的研发范围

## 交付目标

落实产品批准的 5.0.0 两项延期。按任务、阶段、版本及阻断报告限制开发可继续的范围。

## 实施和验收

在质量校验与 M6 研发就绪检查中识别登记项。仍拒绝任务自身流转、显式依赖、未批准的其他阻断和正式验收。用单测覆盖错配和缺失证据，核对阶段进度与发布检查。
