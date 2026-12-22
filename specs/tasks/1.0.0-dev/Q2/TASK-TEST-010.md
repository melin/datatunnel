---
schemaVersion: '1.0'
id: TASK-TEST-010
type: task
title: 夜间与候选运行清单复核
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
- TASK-TEST-009
workPackage: Q2.4
milestone: Q2
components:
- dev/risks
- tools/requirements
- .github/workflows
verification:
- unit
completion:
  commit: afae56e2bf8e13f07379df6ff6616243125f463a
  report: specs/reports/1.0.0-dev/Q2/TASK-TEST-010.md
  expected: 按触发范围独立校验，拒绝错配、漏项及跨尝试拼接
  actual: 主机 54 项通过，本机候选及夜间各 64 项待审，默认分支调度未运行
---

# TASK-TEST-010 · 夜间与候选运行清单复核

## 交付与验收

分层调度，验证预期集合与证据完整性、预算和回退。强制门禁另行审核。
