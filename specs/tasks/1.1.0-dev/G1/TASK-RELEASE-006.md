---
schemaVersion: '1.0'
id: TASK-RELEASE-006
type: task
title: 产品版本和标签
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
status: DONE
size: M
requirements:
- TR-RELEASE-004
designs:
- TDS-RELEASE-004
criteria:
- AC-TR-RELEASE-004-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
verification:
- unit
completion:
  commit: a2ac5d4fc5e478fef1a3380c33c9562e512c3759
  report: specs/reports/governance/TASK-RELEASE-006.md
  expected: 按产品 SemVer 使用 SNAPSHOT 和带注释的 tag- 前缀，候选序号从 1 开始
  actual: 候选与 GA 标签测试通过，错误版本、轻量、重复及零编号被拒绝。
---

# TASK-RELEASE-006 · 产品版本和标签

## 交付

用版本校验器核对 Maven 版本、标签和对象类型。先检查现有标签，再按授权创建，不移动标签。

## 验收

按产品 SemVer 使用 SNAPSHOT 和带注释的 tag- 前缀，候选序号从 1 开始。拒绝版本不符、轻量标签、覆盖或复用已发布标签。保留测试报告，远程操作单独核验。
