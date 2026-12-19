---
schemaVersion: '1.0'
id: TASK-SPARK-002
type: task
title: 命令与 Catalog 适配
domain: SPARK
revision: 1
status: IN_REVIEW
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.2
requirements:
- TR-SPARK-002
designs:
- TDS-SPARK-001
dependsOn:
- TASK-SPARK-001
criteria:
- AC-TR-SPARK-002-01
- AC-TR-SPARK-002-02
components:
- core
- common
verification:
- integration
---

# TASK-SPARK-002 · 命令与 Catalog 适配

## 交付目标

隔离运行版本。落实命令与 Catalog 适配，起始检查范围为 `core`。稳定接口保留在 adapter-api，版本实现隔离 ParserInterface、命令、方言异常、Catalog 和监听器。

## 实施边界

在隔离环境准备两个 Catalog 含同名表。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。运行包只带一个适配器，错误分类与行列定位跨版本对照。不改变无关通路的兼容语义。

## 验收与交付

1. 用限定名执行扩展命令，核对读取指定 Catalog 的表且扩展入口不变。
2. 访问不存在的 Catalog，核对返回原始限定名错误，不回退到默认表。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
