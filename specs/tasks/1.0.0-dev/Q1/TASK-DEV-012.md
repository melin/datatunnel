---
schemaVersion: '1.0'
id: TASK-DEV-012
type: task
title: 发布缺口与版本报告一致性
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: M
requirements:
- TR-DEV-005
designs:
- TDS-DEV-001
criteria:
- AC-TR-DEV-005-01
dependsOn:
- TASK-DEV-005
workPackage: Q1.1
milestone: Q1
components:
- tools/requirements
- specs
- docs/planning
verification:
- review
completion:
  commit: d8ee846feca4da62b5a111a8b0b500c58db9ffe5
  report: specs/reports/1.0.0-dev/Q1/TASK-DEV-012.md
  expected: 分版覆盖随全量生成刷新并保留发布缺口
  actual: 分版回归通过，归档风险及 D3，未重绑候选
---

# TASK-DEV-012 · 发布缺口与版本报告一致性

## 交付与验收

核对历史缺陷、变更和发布条件，复验独立环境，汇总 D3。验证 generate all 刷新已维护的分版覆盖报告且不修改冻结基线。复核缺失证据，区分测试运行和发布判定。专项设计仅送审。
