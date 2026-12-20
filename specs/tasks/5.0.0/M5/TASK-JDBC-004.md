---
schemaVersion: '1.0'
id: TASK-JDBC-004
type: task
title: MySQL 批量写入
domain: JDBC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.1
requirements:
- FR-JDBC-003
designs:
- TDS-JDBC-002
dependsOn: []
criteria:
- AC-FR-JDBC-003-01
- AC-FR-JDBC-003-02
components:
- connectors/jdbc
- common
verification:
- integration
completion:
  commit: 6635d3d101c2f64fab9fedb67ab4084cabf34c3d
  report: specs/reports/5.0.0/M5/TASK-JDBC-004.md
  expected: 分别按明确约定的批量与更新语义写入，核对核对值和键，LOAD DATA 行为符合声明。要求纯 APPEND 但实现只支持 REPLACE，核对禁止自动替换原行
  actual: MySQL 主键冲突追加失败且保留旧行，更新与显式 REPLACE 各自核对 6 行。PostgreSQL COPY 6 行回读一致，第二次溢出返回分区 0 和 22003，表仍为 6 行。两张 MySQL 分表各 2 行，来源列可追踪，空匹配拒绝覆盖
---

# TASK-JDBC-004 · MySQL 批量写入

## 交付目标

认证真实通路。落实MySQL 批量写入，起始检查范围为 `connectors/jdbc`。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 实施边界

在隔离环境准备主键表含冲突键、引号及 Unicode 数据。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。不改变无关通路的兼容语义。

## 验收与交付

1. 分别按明确约定的批量与更新语义写入，核对核对值和键，LOAD DATA 行为符合声明。
2. 要求纯 APPEND 但实现只支持 REPLACE，核对禁止自动替换原行。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
