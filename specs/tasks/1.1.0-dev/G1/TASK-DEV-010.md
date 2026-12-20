---
schemaVersion: '1.0'
id: TASK-DEV-010
type: task
title: 补丁回移与紧急修复
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: IN_PROGRESS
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
---

# TASK-DEV-010 · 补丁回移与紧急修复

## 交付

从目标分支建立短分支，核对来源、需求、独立矩阵和回滚计划。冲突时停止并人工复核，未批准不得发布。

## 验收

回移使用 cherry-pick -x 并保留 FRS 和原提交，紧急补丁从受影响版本单独建 PR 并向主干同步。拒绝无来源的回移或整条主干合入维护分支。保留测试报告，远程操作单独核验。
