---
schemaVersion: '1.0'
id: TASK-JDBC-006
type: task
title: Oracle 与 SQL Server 认证
domain: JDBC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.3
requirements:
- FR-JDBC-005
designs:
- TDS-CONN-002
dependsOn: []
criteria:
- AC-FR-JDBC-005-01
- AC-FR-JDBC-005-02
components:
- connectors/jdbc
- common
verification:
- integration
completion:
  commit: ed55d9bb99e9359123ad52c0949f61c298ccb0ff
  report: specs/reports/5.0.0/M5/TASK-JDBC-006.md
  expected: Oracle 与 SQL Server 保留字键和高精度金额往返一致，超限转化写入前明确拒绝
  actual: 两库各四组读写与精度拒绝通过，超限后目标仍一行，清理后测试表残留均为零
---

# TASK-JDBC-006 · Oracle 与 SQL Server 认证

## 交付目标

认证真实通路。落实Oracle 与 SQL Server 认证，起始检查范围为 `connectors/jdbc`。按协议、驱动、目标版本、方向建认证记录，复制与导出使用独立目录和输出清单。

## 实施边界

在隔离环境准备两类独立目标含保留字和高精度列。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。不改变无关通路的兼容语义。

## 验收与交付

1. 通过各自方言读写再对照键值，核对每一方向单列驱动与结果。
2. 任一方言不支持精度，核对给出明确转换错误，不默默截断。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
