---
schemaVersion: '1.0'
id: TASK-TEST-006
type: task
title: 场景选择与执行证据核对
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: M
requirements:
- TR-TEST-006
designs:
- TDS-TEST-004
criteria:
- AC-TR-TEST-006-01
- AC-TR-TEST-006-05
dependsOn:
- TASK-TEST-003
- TASK-TEST-005
workPackage: Q2.1
milestone: Q2
components:
- dev/risks
- tools/requirements
- .github/workflows
verification:
- unit
completion:
  commit: 8b89d3086304e79ff9ad4cf6f440b4abb272cfd3
  report: specs/reports/1.0.0-dev/Q2/TASK-TEST-006.md
  expected: 必需组合逐项校验并拒绝替换
  actual: 六项专项和全部 44 项治理测试通过，待审结果独立输出
---

# TASK-TEST-006 · 场景选择与执行证据核对

## 交付与验收

复用规划文档判定，按受审清单核对运行组合、修订和原始报告。只生成待审结果，不修改正式证据或保护规则。
