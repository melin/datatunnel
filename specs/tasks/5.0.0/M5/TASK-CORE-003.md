---
schemaVersion: '1.0'
id: TASK-CORE-003
type: task
title: Spark 表与调试输出
domain: CORE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.1
requirements:
- FR-CORE-003
designs:
- TDS-JDBC-002
dependsOn: []
criteria:
- AC-FR-CORE-003-01
- AC-FR-CORE-003-02
components:
- core
verification:
- integration
completion:
  commit: 0c946e520f374ea0caac5b1d3098f0b20d880d09
  report: specs/reports/5.0.0/M5/TASK-CORE-003.md
  expected: 将 Hive 查询结果分别写入隔离表及 Log，核对行集一致且 Log 描述只声明写入。将 Log 作为读取端，核对按方向明确拒绝
  actual: 两个查询结果行完全相同，Log 读取抛出 Missing source，既有 PluginChecks 检查 WRITE 描述。
---

# TASK-CORE-003 · Spark 表与调试输出

## 交付目标

认证真实通路。落实Spark 表与调试输出，起始检查范围为 `core`。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 实施边界

在隔离环境准备临时 Catalog 表和仅写 Log。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。不改变无关通路的兼容语义。

## 验收与交付

1. 将 Hive 查询结果分别写入隔离表及 Log，核对行集一致且 Log 描述只声明写入。
2. 将 Log 作为读取端，核对按方向明确拒绝。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
