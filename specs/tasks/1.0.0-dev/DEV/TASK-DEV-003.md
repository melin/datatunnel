---
schemaVersion: '1.0'
id: TASK-DEV-003
type: task
title: Codex 需求驱动研发
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: S
milestone: DEV
workPackage: DEV.1
requirements:
- TR-DEV-003
designs:
- TDS-DEV-001
dependsOn: []
criteria:
- AC-TR-DEV-003-01
components:
- AGENTS.md
verification:
- review
completion:
  commit: bad4ec7b8d9593fda0b2597d72e0f299c0e9305d
  report: specs/reports/governance/TASK-DEV-003.md
  expected: 授权与评审边界一致
  actual: 对照研发 Q38～55 复核 AGENTS.md 和三个开发技能通过
---

# TASK-DEV-003 · Codex 需求驱动研发

## 交付目标

执行开发、评审及交付。涉及 `AGENTS.md`，不变更产品行为。

## 验收与交付

记录范围、风险、阻断和授权边界，禁止自行扩大范围或推送发布。提交验证结果和变更引用。
