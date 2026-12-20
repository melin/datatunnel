---
schemaVersion: '1.0'
id: TASK-DEV-007
type: task
title: 分支生命周期
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: IN_PROGRESS
size: M
requirements:
- TR-DEV-006
designs:
- TDS-DEV-002
criteria:
- AC-TR-DEV-006-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
verification:
- unit
---

# TASK-DEV-007 · 分支生命周期

## 交付

按目标 SHA 执行 git merge-base --is-ancestor，分支命名白名单和工作树状态与 PR、检查结果共同决定清理资格。仅输出计划，不直接删除。

## 验收

保留旧主干，仅允许删除已合入且无依赖的指定短分支。存在独有提交、脏工作树或主干验证未通过时拒绝清理。保留测试报告，远程操作单独核验。
