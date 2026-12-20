---
schemaVersion: '1.0'
id: TASK-COMMIT-001
type: task
title: 首版覆盖保护
domain: COMMIT
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.4
requirements:
- FR-COMMIT-002
designs:
- TDS-COMMIT-001
dependsOn:
- TASK-JDBC-004
- TASK-JDBC-005
criteria:
- AC-FR-COMMIT-002-01
- AC-FR-COMMIT-002-02
components:
- connectors/jdbc
- common
verification:
- fault-injection
completion:
  commit: 8518e23c8bfed8aa9559ed2a31ae4b47b968b0b0
  report: specs/reports/5.0.0/M5/TASK-COMMIT-001.md
  expected: 在新数据首分片后中断，核对旧表内容与依赖保留，或不安全路径已在首次写前拒绝。要求无法提供的安全模式，核对明确拒绝且不回退普通覆盖
  actual: PostgreSQL 首分区两行有效，第二分区触发目标检查约束，旧键 1 到 10000、视图及约束保持。三种不支持的请求全部拒绝，后续事务成功发布 10001 和 10002
---

# TASK-COMMIT-001 · 首版覆盖保护

## 交付目标

认证真实通路。落实首版覆盖保护，起始检查范围为 `connectors/jdbc`。在首次外部写前确定保护与重试条件，故障时区分未发布、已发布和未知。

## 实施边界

在隔离环境准备目标含一万行旧数据与依赖对象。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。未知提交保留证据并停止，5.0 不承诺跨重启位点补记。不改变无关通路的兼容语义。

## 验收与交付

1. 在新数据首分片后中断，核对旧表内容与依赖保留，或不安全路径已在首次写前拒绝。
2. 要求无法提供的安全模式，核对明确拒绝且不回退普通覆盖。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
