---
schemaVersion: '1.0'
id: TDS-TEST-003
type: design
title: 发行证据与合并门禁
domain: TEST
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-TEST-005
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-TEST-003 · 发行证据与合并门禁

## 接口与执行流程

按提交、运行线、JDK、产物 SHA 和用例集合关联证据。merge-gate 从预期集合逐项校验，拒绝陈旧或空集合。README 命令变更触发完整矩阵。保留既有 Spark 与候选检查，阶段外的场景单列。

## 验证边界

- AC-TR-TEST-005-01 由 .github/workflows/dev/release 保证。逐一输入汇总检查并修改 README 命令，核对仅全部匹配的必需矩阵成功，异常逐项可定位，文档命令触发全量。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
