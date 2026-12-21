---
schemaVersion: '1.0'
id: TASK-SPARK-007
type: task
title: 集群提交与可观察状态
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-SPARK-001
designs:
- TDS-SPARK-004
criteria:
- AC-FR-SPARK-001-01
- AC-FR-SPARK-001-02
- AC-FR-SPARK-001-03
dependsOn:
- TASK-CLI-010
workPackage: D2.7
milestone: D2
components:
- cli
- core
- docs/deployment
verification:
- end-to-end
- review
completion:
  commit: ced02defad7988390ac6c1a4ac4555e368acd894
  report: specs/reports/5.0.0/D2/TASK-SPARK-007.md
  expected: 集群在执行前核对资源，状态不明时不误报成功
  actual: 四组 Standalone 通过，YARN 控制契约通过，真实队列阻塞，Kubernetes 仅参考
---

# TASK-SPARK-007 · 集群提交与可观察状态

## D2-C 交付

按后端记录 application-id、资源摘要、提交与最终状态。仅可靠后端开放查询和取消。Driver 和 Executor 分别验证分发资源。无法确认时返回未知并要求人工核对，禁止自动重提。

## 回归

- A19 Standalone。在 client 运行并注入一端缺少资源。预期双端一致时结果可核对，缺失时明确失败。
- A20 YARN。执行 client 任务，测试查询、取消和状态丢失。预期按能力返回真实状态，不能确认时不报执行成功或重提。
- A21 Kubernetes。评审参考配置中的资源与状态限制。预期清楚标记仅参考，不计入真实集群认证。
