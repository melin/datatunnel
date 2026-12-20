---
schemaVersion: '1.0'
id: TASK-OLAP-001
type: task
title: 分析库专用读写
domain: OLAP
revision: 1
status: IN_PROGRESS
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.3
requirements:
- FR-OLAP-001
designs:
- TDS-CONN-002
dependsOn: []
criteria:
- AC-FR-OLAP-001-01
- AC-FR-OLAP-001-02
components:
- connectors
- common
verification:
- integration
blocked: true
blockReason: 缺少 Doris 与 StarRocks 隔离集群和匹配运行时。待两库各自验证导入、回读及单端失败隔离后恢复。
---

# TASK-OLAP-001 · 分析库专用读写

## 交付目标

认证真实通路。落实分析库专用读写，起始检查范围为 `connectors`。按协议、驱动、目标版本、方向建认证记录，复制与导出使用独立目录和输出清单。

## 实施边界

在隔离环境准备Doris 与 StarRocks 各自匹配的插件。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。不改变无关通路的兼容语义。

## 验收与交付

1. 分别执行批量导入和读取，核对按数据库和方向保留各自核对结果。
2. 一端导入报告失败，核对仅失败组合阻断且不得借另一端认证。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
