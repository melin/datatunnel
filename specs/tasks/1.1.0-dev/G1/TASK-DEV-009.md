---
schemaVersion: '1.0'
id: TASK-DEV-009
type: task
title: 统一合并门禁
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: DONE
size: M
requirements:
- TR-DEV-008
designs:
- TDS-DEV-004
criteria:
- AC-TR-DEV-008-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
- .github/workflows
verification:
- unit
completion:
  commit: fc44d5fc13b6eb12890fb13a968445a53c5b3239
  report: specs/reports/governance/TASK-DEV-009.md
  expected: FRS 必跑，只有明确文档范围允许跳过 Spark，完整路径执行双 Spark 四环境及候选汇总
  actual: 文档和完整计划的状态组合测试通过，取消、意外跳过及缺失证明被拒绝，actionlint 静态检查通过。
---

# TASK-DEV-009 · 统一合并门禁

## 交付

由常驻工作流计算变更，调用 Spark 与候选可复用工作流。merge-gate 在 always 条件下核对每项结果，主干推送强制完整验证。

## 验收

FRS 必跑，只有明确文档范围允许跳过 Spark，完整路径执行双 Spark 四环境及候选汇总。依赖失败、取消、意外跳过、未知计划必须阻断。保留测试报告，远程操作单独核验。
