---
schemaVersion: '1.0'
id: TASK-CONN-003
type: task
title: 条件能力校验
domain: CONN
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M4
workPackage: M4.1
requirements:
- FR-CONN-002
designs:
- TDS-CONN-001
dependsOn:
- TASK-CONN-002
criteria:
- AC-FR-CONN-002-01
- AC-FR-CONN-002-02
components:
- connectors
- common
verification:
- integration
completion:
  commit: 82f05d2e0c8e659b44c7f6ee53ace3a8d3ac7cbc
  report: specs/reports/5.0.0/M4/TASK-CONN-003.md
  expected: 请求按唯一键更新，核对返回可执行计划并保留键定义。移除唯一键再做预检，核对明确拒绝该组合
  actual: PluginChecks 通过 H2 主键元数据生成含 ID 的计划，执行后仅有一行 new。版本不符、移除主键后预检和旧计划执行均拒绝。两条 Scala 线的 Hive 与 Spark 命中同一 Bee 源，Log 仅有
    WRITE，未授予原子提交
---

# TASK-CONN-003 · 条件能力校验

## 交付目标

扩展插件。落实条件能力校验，起始检查范围为 `connectors`。启动时加载描述符，统一名称和别名索引，旧 Bee SPI 通过适配器包装。

## 实施边界

在隔离环境准备静态支持 UPSERT 且目标有唯一键。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。同名冲突输出双方，能力与实际键或目标版本不匹配则拒绝。不改变无关通路的兼容语义。

## 验收与交付

1. 请求按唯一键更新，核对返回可执行计划并保留键定义。
2. 移除唯一键再做预检，核对明确拒绝该组合。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
