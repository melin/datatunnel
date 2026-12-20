---
schemaVersion: '1.0'
id: TASK-RELEASE-001
type: task
title: 三类发行物
domain: RELEASE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M6
workPackage: M6.2
requirements:
- TR-RELEASE-001
designs:
- TDS-RELEASE-001
dependsOn:
- TASK-CLI-001
criteria:
- AC-TR-RELEASE-001-01
- AC-TR-RELEASE-001-02
components:
- assembly
verification:
- end-to-end
completion:
  commit: 15f0e0935389a893d3bb8204690b3e935e8cb378
  report: specs/reports/5.0.0/M6/TASK-RELEASE-001.md
  expected: 仅使用候选包在干净环境安装与查询，核对指纹、许可证、二进制范围和 SDK 坐标完整。引入另一 Spark 构件，核对安装检查拒绝冲突
  actual: 四组离线安装和插件查询通过，核对内嵌 Apache-2.0、SDK 坐标和外部依赖摘要。混入异线 ZIP、额外 JAR 和缺依赖均拒绝
---

# TASK-RELEASE-001 · 三类发行物

## 交付目标

验收候选包。落实三类发行物，起始检查范围为 `assembly`。按同一提交组装两套 Runtime、插件包与 SDK，清单绑定二进制目标和构件摘要。

## 实施边界

在隔离环境准备同一提交构建的两个运行包及插件和 SDK。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。安装仅使用候选包及声明的外部依赖，拒绝跨版本混装。不改变无关通路的兼容语义。

## 验收与交付

1. 仅使用候选包在干净环境安装与查询，核对指纹、许可证、二进制范围和 SDK 坐标完整。
2. 引入另一 Spark 构件，核对安装检查拒绝冲突。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
