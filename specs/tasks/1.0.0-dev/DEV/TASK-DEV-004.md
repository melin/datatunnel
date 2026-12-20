---
schemaVersion: '1.0'
id: TASK-DEV-004
type: task
title: 研发质量门禁
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: S
milestone: DEV
workPackage: DEV.1
requirements:
- TR-DEV-004
designs:
- TDS-DEV-001
dependsOn: []
criteria:
- AC-TR-DEV-004-01
components:
- .githooks
verification:
- integration
completion:
  commit: 028de7e907d0addd03402e328e530b5872d04140
  report: specs/reports/governance/TASK-DEV-004.md
  expected: 本地钩子拒绝错误提交并接入 CI
  actual: 实际钩子对无 ID 消息返回非零，有效提交通过
---

# TASK-DEV-004 · 研发质量门禁

## 交付目标

执行仓库钩子和持续集成检查。涉及 `.githooks`，不变更产品行为。

## 验收与交付

拒绝无效提交与规格，保留已有钩子，检查失败以非零状态退出。提交验证结果和变更引用。
