---
schemaVersion: '1.0'
id: TASK-TEST-011
type: task
title: 移除夜间触发并保留候选完整回放
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: IN_REVIEW
size: S
requirements:
- TR-TEST-006
designs:
- TDS-TEST-004
criteria:
- AC-TR-TEST-006-01
- AC-TR-TEST-006-05
dependsOn:
- TASK-TEST-010
workPackage: Q2.4
milestone: Q2
components:
- dev/risks
- tools/requirements
- .github/workflows
verification:
- unit
---

# TASK-TEST-011 · 移除夜间触发并保留候选完整回放

## 交付与验收

按 CR-TEST-001 取消夜间测试。校验工作流仅接受 PR 调用和手动候选，拒绝旧模式。候选仍覆盖 64 项，不修改合并门禁。
