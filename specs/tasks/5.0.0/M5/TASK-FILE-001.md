---
schemaVersion: '1.0'
id: TASK-FILE-001
type: task
title: 文件格式与路径
domain: FILE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.1
requirements:
- FR-FILE-001
designs:
- TDS-JDBC-002
dependsOn: []
criteria:
- AC-FR-FILE-001-01
- AC-FR-FILE-001-02
components:
- connectors
- common
verification:
- integration
completion:
  commit: 6185d942616a493ff343ef41d577b184cfeca950
  report: specs/reports/5.0.0/M5/TASK-FILE-001.md
  expected: 分别以 CSV、Parquet 写入再读取，核对行集、表头与旧 fileCount 行为可核对。选择未支持的存储格式组合，核对拒绝执行且不留下成功标记
  actual: HDFS 与 S3 插件分别按 CSV、Parquet 写入和回读两行，列名及行值一致，fileCount=1 均为单文件。双列 TEXT 被拒且不产生 _SUCCESS
---

# TASK-FILE-001 · 文件格式与路径

## 交付目标

认证真实通路。落实文件格式与路径，起始检查范围为 `connectors`。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 实施边界

在隔离环境准备HDFS 和 S3 隔离目录及相同订单样本。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。不改变无关通路的兼容语义。

## 验收与交付

1. 分别以 CSV、Parquet 写入再读取，核对行集、表头与旧 fileCount 行为可核对。
2. 选择未支持的存储格式组合，核对拒绝执行且不留下成功标记。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
