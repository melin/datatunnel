---
schemaVersion: '1.0'
id: TASK-COMMIT-002
type: task
title: R01 覆盖风险复现
domain: COMMIT
revision: 1
status: IN_PROGRESS
size: S
targetVersion: 5.0.0
milestone: M0
workPackage: M0.3
requirements:
- FR-COMMIT-002
designs:
- TDS-TEST-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-FR-COMMIT-002-01
components:
- connectors/jdbc
verification:
- fault-injection
---

# TASK-COMMIT-002 · R01 覆盖风险复现

## 复现实验

仅在隔离 JDBC 库创建旧表及依赖视图。记录内容和 DDL，写入新数据期间注入首分片后失败。比对表可见性、原键集与对象依赖，归档重现路径并登记实际缺陷。若当前版本已拒绝危险操作，记录拒绝点。后续修复由 M5.4 验收。

## 交付边界

提交可重放的隔离试验、环境、实际差异与复核结论。此项仅验证现状，不能用旧构件结果替代正式验收。
