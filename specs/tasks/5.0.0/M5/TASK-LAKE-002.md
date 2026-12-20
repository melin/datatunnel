---
schemaVersion: '1.0'
id: TASK-LAKE-002
type: task
title: Iceberg 批量通路
domain: LAKE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.2
requirements:
- FR-LAKE-002
designs:
- TDS-LAKE-001
dependsOn:
- TASK-JDBC-005
- TASK-CORE-003
criteria:
- AC-FR-LAKE-002-01
- AC-FR-LAKE-002-02
components:
- connectors
- common
verification:
- integration
completion:
  commit: add75624e65f47a61df54ae9f5d7f8de8cf918d8
  report: specs/reports/5.0.0/M5/TASK-LAKE-002.md
  expected: 写入 Iceberg 并按限定名回读，核对核对值及分区，Kafka 插件不作为前提。加载错误版本的 Runtime，核对禁止混装并提示目标版本
  actual: MySQL 8 和 PostgreSQL 16 各两行回写源库新表，键、金额、时间戳与分区值均相等，Iceberg 两分区。缺 Paimon 和错线 Iceberg 被拒绝，未创建仓库
---

# TASK-LAKE-002 · Iceberg 批量通路

## 交付目标

认证真实通路。落实Iceberg 批量通路，起始检查范围为 `connectors`。把 Catalog 和专用 Runtime 移到各湖表插件，执行数据库入湖与隔离回写。

## 实施边界

在隔离环境准备PostgreSQL 样本及隔离 Catalog。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。保持 Kafka 原路径兼容，缺匹配 Runtime 明确标记未认证。不改变无关通路的兼容语义。

## 验收与交付

1. 写入 Iceberg 并按限定名回读，核对核对值及分区，Kafka 插件不作为前提。
2. 加载错误版本的 Runtime，核对禁止混装并提示目标版本。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
