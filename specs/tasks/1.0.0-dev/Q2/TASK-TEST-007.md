---
schemaVersion: '1.0'
id: TASK-TEST-007
type: task
title: 三入口合成数据和多重集对账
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
- AC-TR-TEST-006-03
dependsOn:
- TASK-TEST-006
workPackage: Q2.2
milestone: Q2
components:
- dev/risks
- tools/requirements
- .github/workflows
verification:
- end-to-end
completion:
  commit: 1e8514bc1ad80f4518429e63ef0005ad1b9aae8d
  report: specs/reports/1.0.0-dev/Q2/TASK-TEST-007.md
  expected: 四组三入口多重集一致，等量差异可检出
  actual: 12 次 H2 传输、4 次 Log 及 36 次负例通过，28 份方向报告待审
---

# TASK-TEST-007 · 三入口合成数据和多重集对账

## 交付与验收

本机临时文件和 Log 起步。SQL、CLI、SDK 运行同一 H2 文件样本，独立回读。核对类型、重复键、中文、空值和精度，注入交换、等量重复与丢失。四组验证，输出脱敏差异。
