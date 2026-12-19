---
schemaVersion: '1.0'
id: TASK-COMPAT-001
type: task
title: 字节码与依赖兼容
domain: COMPAT
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.1
requirements:
- NFR-COMPAT-001
designs:
- TDS-BUILD-002
dependsOn:
- TASK-BUILD-003
criteria:
- AC-NFR-COMPAT-001-01
- AC-NFR-COMPAT-001-02
components:
- core
verification:
- build
completion:
  commit: f1fc4139febeeb614317b6ab63e5424b25c63dcc
  report: specs/reports/5.0.0/M1/TASK-COMPAT-001.md
  expected: 识别混合 Scala 和过高字节码
  actual: 两线开发包扫描通过，错标签、错 Scala、major 61 负例被拦截
---

# TASK-COMPAT-001 · 字节码与依赖兼容

## 交付目标

隔离运行版本。落实字节码与依赖兼容，起始检查范围为 `core`。以 BOM 绑定 Spark、Scala、ANTLR 及 Maven 插件版本，两个 Profile 选择互斥 adapter。

## 实施边界

在隔离环境准备公共模块、Scala 插件及两套发行依赖。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。在 validate 拒绝组合冲突，检查产物类路径和字节码。不改变无关通路的兼容语义。

## 验收与交付

1. 扫描最终类路径及实际字节码，核对公共模块和存量线兼容 Java 11，主力线兼容 Java 17。
2. 注入不匹配 Scala 后缀或高版本类，核对构建检查报告冲突坐标。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
