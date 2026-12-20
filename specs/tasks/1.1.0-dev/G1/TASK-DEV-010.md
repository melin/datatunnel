---
schemaVersion: '1.0'
id: TASK-DEV-010
type: task
title: 补丁回移与紧急修复
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: DONE
size: M
requirements:
- TR-DEV-009
designs:
- TDS-DEV-005
criteria:
- AC-TR-DEV-009-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
verification:
- unit
completion:
  commit: a2ac5d4fc5e478fef1a3380c33c9562e512c3759
  report: specs/reports/governance/TASK-DEV-010.md
  expected: 回移使用 cherry-pick -x 并保留 FRS 和原提交，紧急补丁从受影响版本单独建 PR 并向主干同步
  actual: 模拟来源检查通过，遗漏需求、无来源、合并提交回移被拒绝。Hotfix 路径按规范复核。
---

# TASK-DEV-010 · 补丁回移与紧急修复

## 交付

从目标分支建立短分支，核对来源、需求、独立矩阵和回滚计划。冲突时停止并人工复核，未批准不得发布。

## 验收

回移使用 cherry-pick -x 并保留 FRS 和原提交，紧急补丁从受影响版本单独建 PR 并向主干同步。拒绝无来源的回移或整条主干合入维护分支。保留测试报告，远程操作单独核验。
