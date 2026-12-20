---
schemaVersion: '1.0'
id: TDS-RELEASE-005
type: design
title: 版本支持与构件推广
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
status: APPROVED
requirements:
- TR-RELEASE-005
references:
- docs/planning/branch-decisions.md
---

# TDS-RELEASE-005 · 版本支持与构件推广

## AC-TR-RELEASE-005-01 的实现

校验两套 collect 锁、运行版本及发布目标。仅校验，不发布。历史 3.x 与旧主干归档不新增承诺，验证失败另建候选。

在 host 侧执行，Spark 3.5 和 4.1 仍按各自 Scala 与 JDK 矩阵验证。检查失败保留诊断与原引用，修复后重新验证。
