---
schemaVersion: '1.0'
id: TASK-TEST-005
type: task
title: 发行证据与合并门禁
domain: TEST
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-TEST-005
designs:
- TDS-TEST-003
criteria:
- AC-TR-TEST-005-01
dependsOn:
- TASK-DOC-010
- TASK-PERF-003
workPackage: D2.8
milestone: D2
components:
- .github/workflows
- dev/release
verification:
- integration
completion:
  commit: 700dae6b2aa7e6362fe29f373ba9034547dc5a52
  report: specs/reports/5.0.0/D2/TASK-TEST-005.md
  expected: 只接受完整匹配的构建和运行证据
  actual: 本地汇总反例、工作流依赖与文档路径判定通过，远程结果单独核对
---

# TASK-TEST-005 · 发行证据与合并门禁

## D2-C 交付

按提交、运行线、JDK、产物 SHA 和用例集合关联证据。merge-gate 从预期集合逐项校验，拒绝陈旧或空集合。README 命令变更触发完整矩阵。保留既有 Spark 与候选检查，阶段外的场景单列。

## 回归

- A06 证据完整性。逐一输入汇总检查并修改 README 命令。预期仅全部匹配的必需矩阵成功，异常逐项可定位，文档命令触发全量。
