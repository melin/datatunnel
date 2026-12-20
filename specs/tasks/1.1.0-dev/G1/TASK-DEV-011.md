---
schemaVersion: '1.0'
id: TASK-DEV-011
type: task
title: Codex 研发授权
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: DONE
size: M
requirements:
- TR-DEV-010
designs:
- TDS-DEV-006
criteria:
- AC-TR-DEV-010-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
- .agents/skills/dt-branch
verification:
- unit
completion:
  commit: a2ac5d4fc5e478fef1a3380c33c9562e512c3759
  report: specs/reports/governance/TASK-DEV-011.md
  expected: 允许推送需求分支和创建草稿 PR，合并、保护设置和正式发行按专项授权
  actual: AGENTS 与 dt-branch 的权限边界文本回归及人工核对通过。未赋予后续常规合并权限。
---

# TASK-DEV-011 · Codex 研发授权

## 交付

AGENTS 与 dt-branch 共同约束执行前检查、自动操作范围及失败恢复。区分一次性汇总授权和未来日常权限。

## 验收

允许推送需求分支和创建草稿 PR，合并、保护设置和正式发行按专项授权。不得扩大到未授权分支、其他仓库或生产环境。保留测试报告，远程操作单独核验。
