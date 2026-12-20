---
schemaVersion: '1.0'
id: TASK-LAKE-001
type: task
title: Paimon 批量通路
domain: LAKE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.2
requirements:
- FR-LAKE-001
designs:
- TDS-LAKE-001
dependsOn:
- TASK-JDBC-004
- TASK-CORE-003
criteria:
- AC-FR-LAKE-001-01
- AC-FR-LAKE-001-02
components:
- connectors
- common
verification:
- integration
completion:
  commit: add75624e65f47a61df54ae9f5d7f8de8cf918d8
  report: specs/reports/5.0.0/M5/TASK-LAKE-001.md
  expected: 写入隔离 Paimon 表再经 Spark 回写 JDBC，核对往返主键集合与金额精度一致。缺匹配 Paimon Runtime，核对写入前指出缺口
  actual: MySQL 8 和 PostgreSQL 16 各两行回写源库新表，键、金额、时间戳与分区值均相等，Iceberg 两分区。缺 Paimon 和错线 Iceberg 被拒绝，未创建仓库
---

# TASK-LAKE-001 · Paimon 批量通路

## 交付目标

认证真实通路。落实Paimon 批量通路，起始检查范围为 `connectors`。把 Catalog 和专用 Runtime 移到各湖表插件，执行数据库入湖与隔离回写。

## 实施边界

在隔离环境准备MySQL 样本含主键、金额和时间戳。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。保持 Kafka 原路径兼容，缺匹配 Runtime 明确标记未认证。不改变无关通路的兼容语义。

## 验收与交付

1. 写入隔离 Paimon 表再经 Spark 回写 JDBC，核对往返主键集合与金额精度一致。
2. 缺匹配 Paimon Runtime，核对写入前指出缺口。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
