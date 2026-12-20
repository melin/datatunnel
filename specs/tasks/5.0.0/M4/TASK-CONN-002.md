---
schemaVersion: '1.0'
id: TASK-CONN-002
type: task
title: 动态标识注册
domain: CONN
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M4
workPackage: M4.1
requirements:
- FR-CONN-001
designs:
- TDS-CONN-001
dependsOn: []
criteria:
- AC-FR-CONN-001-01
- AC-FR-CONN-001-02
components:
- connectors
- common
verification:
- integration
completion:
  commit: 9f1825c1ad18f49d5fd05b70681e45e8915e6736
  report: specs/reports/5.0.0/M4/TASK-CONN-002.md
  expected: 用主名称和别名分别执行 HELP 与读取，核对两次解析同一提供者且不需修改 Core。另一实现声明相同别名，核对拒绝并报告双方来源
  actual: PluginChecks 使用独立 sample.jar，sample 与 demo-read 命中同一实例，HELP 返回 columns，Log 两次收到 41 和 42。重复别名报告两个类及来源并拒绝注册
---

# TASK-CONN-002 · 动态标识注册

## 交付目标

扩展插件。落实动态标识注册，起始检查范围为 `connectors`。启动时加载描述符，统一名称和别名索引，旧 Bee SPI 通过适配器包装。

## 实施边界

在隔离环境准备未进入 DataSourceType 的外部单向插件。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。同名冲突输出双方，能力与实际键或目标版本不匹配则拒绝。不改变无关通路的兼容语义。

## 验收与交付

1. 用主名称和别名分别执行 HELP 与读取，核对两次解析同一提供者且不需修改 Core。
2. 另一实现声明相同别名，核对拒绝并报告双方来源。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
