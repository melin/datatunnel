---
schemaVersion: '1.0'
id: TASK-JDBC-005
type: task
title: PostgreSQL 批量写入
domain: JDBC
revision: 1
status: IN_PROGRESS
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.1
requirements:
- FR-JDBC-004
designs:
- TDS-JDBC-002
dependsOn: []
criteria:
- AC-FR-JDBC-004-01
- AC-FR-JDBC-004-02
components:
- connectors/jdbc
- common
verification:
- integration
---

# TASK-JDBC-005 · PostgreSQL 批量写入

## 交付目标

认证真实通路。落实PostgreSQL 批量写入，起始检查范围为 `connectors/jdbc`。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 实施边界

在隔离环境准备含空串、NULL、换行和精确金额的样本。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。不改变无关通路的兼容语义。

## 验收与交付

1. 用 COPY 导入隔离表并回读，核对行值与源一致且空串区别于 NULL。
2. 某批字段超出目标精度，核对报告失败范围，不把部分结果标成功。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
