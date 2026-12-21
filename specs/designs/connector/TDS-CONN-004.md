---
schemaVersion: '1.0'
id: TDS-CONN-004
type: design
title: 插件加载与双端隔离
domain: CONN
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-CONN-003
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-CONN-004 · 插件加载与双端隔离

## 接口与执行流程

构建别名到模块索引，按作业生成依赖闭包，Driver 与 Executor 使用相同摘要和加载顺序。显式父包白名单，私有库冲突时使用独立加载器，关闭时释放资源。禁止静默覆盖共享 API。

## 验证边界

- AC-TR-CONN-003-01 由 connectors/core/cli 保证。在两端记录实际类来源并执行读写，核对私有版本互不污染，未选库未加载，别名与公共 ABI 冲突、须进程隔离的组合均拒绝。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
