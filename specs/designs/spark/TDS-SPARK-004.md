---
schemaVersion: '1.0'
id: TDS-SPARK-004
type: design
title: 集群提交与可观察状态
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-SPARK-001
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-SPARK-004 · 集群提交与可观察状态

## 接口与执行流程

按后端记录 application-id、资源摘要、提交与最终状态。仅可靠后端开放查询和取消。Driver 和 Executor 分别验证分发资源。无法确认时返回未知并要求人工核对，禁止自动重提。

## 验证边界

- AC-FR-SPARK-001-01 由 cli/core/docs/deployment 保证。在 client 运行并注入一端缺少资源，核对双端一致时结果可核对，缺失时明确失败。
- AC-FR-SPARK-001-02 由 cli/core/docs/deployment 保证。执行 client 任务，测试查询、取消和状态丢失，核对按能力返回真实状态，不能确认时不报执行成功或重提。
- AC-FR-SPARK-001-03 由 cli/core/docs/deployment 保证。评审参考配置中的资源与状态限制，核对清楚标记仅参考，不计入真实集群认证。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
