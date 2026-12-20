---
schemaVersion: '1.0'
id: TASK-DOC-004
type: task
title: 连接器指南
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-004
designs:
- TDS-DOC-004
criteria:
- AC-TR-DOC-004-01
dependsOn: []
workPackage: D1.4
milestone: D1
components:
- docs/connectors
- connectors
verification:
- unit
completion:
  commit: 75269696080578c3198e38b48d2e616465a0e010
  report: specs/reports/5.0.0/D1/TASK-DOC-004.md
  expected: 每个服务独立说明方向、选项、依赖、示例和风险
  actual: 38 个注册名称各有一页，按方向链接示例。飞书注册异常不提供执行示例。两线发现结果与固定快照一致。
---

# TASK-DOC-004 · 连接器指南

## 交付

合并同名方向，保留别名页，显式列出冲突与缺包。

## 验收

每个服务独立说明方向、选项、依赖、示例和风险。不将 SPI 当作认证。保留测试报告，远程操作单独核验。
