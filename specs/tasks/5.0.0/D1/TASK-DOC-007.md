---
schemaVersion: '1.0'
id: TASK-DOC-007
type: task
title: 文档质量门禁
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-007
designs:
- TDS-DOC-007
criteria:
- AC-TR-DOC-007-01
dependsOn: []
workPackage: D1.7
milestone: D1
components:
- .github/workflows
- dev/docs
verification:
- unit
completion:
  commit: 08733aa49a0fffa29bda721cd017bef704c71f39
  report: specs/reports/5.0.0/D1/TASK-DOC-007.md
  expected: 检查链接、样例和生成一致性，执行相关矩阵
  actual: 102 页、1036 条本地链接检查通过。断链、缺图、锚点、敏感值、重复键、漂移负例通过。工作流静态检查及计划测试通过。
---

# TASK-DOC-007 · 文档质量门禁

## 交付

在常驻工作流加入静态与负例检查，运行线执行文档回归。

## 验收

检查链接、样例和生成一致性，执行相关矩阵。断链、漂移或敏感字面量阻断。保留测试报告，远程操作单独核验。
