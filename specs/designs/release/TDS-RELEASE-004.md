---
schemaVersion: '1.0'
id: TDS-RELEASE-004
type: design
title: 产品版本和标签
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-RELEASE-004
references:
- docs/planning/branch-decisions.md
---

# TDS-RELEASE-004 · 产品版本和标签

## AC-TR-RELEASE-004-01 的实现

用版本校验器核对 Maven 版本、标签和对象类型。先检查现有标签，再按授权创建，不移动标签。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
