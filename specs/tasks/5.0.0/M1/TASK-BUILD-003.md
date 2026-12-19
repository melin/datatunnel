---
schemaVersion: '1.0'
id: TASK-BUILD-003
type: task
title: 统一 Wrapper 与 BOM
domain: BUILD
revision: 1
status: IN_REVIEW
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.1
requirements:
- TR-BUILD-003
designs:
- TDS-BUILD-002
dependsOn: []
criteria:
- AC-TR-BUILD-003-01
- AC-TR-BUILD-003-02
components:
- pom.xml
- assembly/pom.xml
verification:
- build
---

# TASK-BUILD-003 · 统一 Wrapper 与 BOM

## 交付目标

隔离运行版本。落实统一 Wrapper 与 BOM，起始检查范围为 `pom.xml`。以 BOM 绑定 Spark、Scala、ANTLR 及 Maven 插件版本，两个 Profile 选择互斥 adapter。

## 实施边界

在隔离环境准备干净工作区及构建 JDK 17。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。在 validate 拒绝组合冲突，检查产物类路径和字节码。不改变无关通路的兼容语义。

## 验收与交付

1. 通过 Wrapper 分别选择两条 Profile，核对版本来自统一 BOM，构件名称区分目标。
2. 两个互斥 Profile 同时启用，核对在构建前指出冲突并退出。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
