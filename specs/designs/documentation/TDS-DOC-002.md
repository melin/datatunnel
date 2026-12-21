---
schemaVersion: '1.0'
id: TDS-DOC-002
type: design
title: 构建与安装
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-002
references:
- docs/planning/documentation-decisions.md
---

# TDS-DOC-002 · 构建与安装

## AC-TR-DOC-002-01 的实现

按 Wrapper 和发行脚本区分本地、集群、离线依赖及校验路径。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
