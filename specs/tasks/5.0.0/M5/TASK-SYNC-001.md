---
schemaVersion: '1.0'
id: TASK-SYNC-001
type: task
title: 全量同步与历史分表合并
domain: SYNC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.1
requirements:
- FR-SYNC-001
designs:
- TDS-JDBC-002
dependsOn: []
criteria:
- AC-FR-SYNC-001-01
- AC-FR-SYNC-001-02
components:
- core
verification:
- integration
completion:
  commit: 6635d3d101c2f64fab9fedb67ab4084cabf34c3d
  report: specs/reports/5.0.0/M5/TASK-SYNC-001.md
  expected: 全量读取并按旧语义合并到单一目标，核对两表所有预期行出现且来源列可追溯。没有匹配表，核对报空匹配，禁止把目标误清空
  actual: MySQL 主键冲突追加失败且保留旧行，更新与显式 REPLACE 各自核对 6 行。PostgreSQL COPY 6 行回读一致，第二次溢出返回分区 0 和 22003，表仍为 6 行。两张 MySQL 分表各 2 行，来源列可追踪，空匹配拒绝覆盖
---

# TASK-SYNC-001 · 全量同步与历史分表合并

## 交付目标

认证真实通路。落实全量同步与历史分表合并，起始检查范围为 `core`。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 实施边界

在隔离环境准备两个同构订单分表使用正则匹配。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。不改变无关通路的兼容语义。

## 验收与交付

1. 全量读取并按旧语义合并到单一目标，核对两表所有预期行出现且来源列可追溯。
2. 没有匹配表，核对报空匹配，禁止把目标误清空。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
