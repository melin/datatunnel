---
schemaVersion: '1.0'
id: TASK-DOC-006
type: task
title: 可验证示例
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-006
designs:
- TDS-DOC-006
criteria:
- AC-TR-DOC-006-01
dependsOn: []
workPackage: D1.6
milestone: D1
components:
- examples
- docs/examples
- dev/docs
verification:
- unit
completion:
  commit: f2d77d49009b8069e40f9eb8dc1ffed58313b3d9
  report: specs/reports/5.0.0/D1/TASK-DOC-006.md
  expected: 交付可复现数据、SQL、JSON、核对及清理步骤
  actual: 85 条 SQL 四环境解析成功，两条本地输出逐值匹配。JDK 17 两条线的 H2 双入口各三行比对通过，提交异常负例通过。
---

# TASK-DOC-006 · 可验证示例

## 交付

用实际 Spark 解析器检查示例，本地 Log 与 H2 核对结果，外部示例分级。

## 验收

交付可复现数据、SQL、JSON、核对及清理步骤。外部场景未经执行不标通过。保留测试报告，远程操作单独核验。
