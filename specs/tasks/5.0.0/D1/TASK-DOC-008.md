---
schemaVersion: '1.0'
id: TASK-DOC-008
type: task
title: 研发文档同步
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-008
designs:
- TDS-DOC-008
criteria:
- AC-TR-DOC-008-01
dependsOn: []
workPackage: D1.8
milestone: D1
components:
- AGENTS.md
- .agents/skills
- specs/governance
verification:
- unit
completion:
  commit: 942ccf736f7afc0d4c3c6411da4238136337303a
  report: specs/reports/5.0.0/D1/TASK-DOC-008.md
  expected: 研发约定和完成定义要求同步文档与验证
  actual: 检查 AGENTS、完成定义、实施及评审技能的同步条款和禁止只更新时间的约束。单元测试通过。
---

# TASK-DOC-008 · 研发文档同步

## 交付

在 AGENTS、实施和评审技能、完成规范同步维护规则。

## 验收

研发约定和完成定义要求同步文档与验证。禁止仅刷新日期代替验证。保留测试报告，远程操作单独核验。
