---
schemaVersion: '1.0'
id: TDS-BUILD-002
type: design
title: 双构建线
domain: BUILD
revision: 1
status: REVIEWING
requirements:
- TR-BUILD-003
- NFR-COMPAT-001
targetVersion: 5.0.0
references:
- docs/planning/05-spark-compatibility.md
---

# TDS-BUILD-002 · 双构建线

## 设计边界

依据 [既有设计](../../../docs/planning/05-spark-compatibility.md)。以 BOM 绑定 Spark、Scala、ANTLR 及 Maven 插件版本，两个 Profile 选择互斥 adapter。

## 状态与失败

在 validate 拒绝组合冲突，检查产物类路径和字节码。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-BUILD-003 · 通过 Wrapper 分别选择两条 Profile，核对版本来自统一 BOM，构件名称区分目标。两个互斥 Profile 同时启用时，在构建前指出冲突并退出。
- NFR-COMPAT-001 · 扫描最终类路径及实际字节码，核对公共模块和存量线兼容 Java 11，主力线兼容 Java 17。注入不匹配 Scala 后缀或高版本类时，构建检查报告冲突坐标。
