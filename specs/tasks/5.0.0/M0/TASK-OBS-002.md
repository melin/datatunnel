---
schemaVersion: '1.0'
id: TASK-OBS-002
type: task
title: R04 空指标复现
domain: OBS
revision: 1
status: DONE
size: S
targetVersion: 5.0.0
milestone: M0
workPackage: M0.3
requirements:
- FR-OBS-001
designs:
- TDS-TEST-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-FR-OBS-001-01
components:
- core
verification:
- integration
completion:
  commit: 1f30b54d45bcae19a48734941960087aecde7eb2
  report: specs/reports/5.0.0/M0/TASK-OBS-002.md
  expected: 复现 R04 并比对 Listener 与命令输出
  actual: 3、11 行视图串行作业关联 execution 4、8，并发作业关联 14、15，次序随线程变化。每次执行仅输出 execution metrics:[]，提交数未知
---

# TASK-OBS-002 · R04 空指标复现

## 复现实验

在同一会话依次和并发执行不同输入规模的两条查询。关联 SQL execution、Listener 事件和 printMetrics 输出，记录空数组与未知提交数的差异。若统计缺失，保存可重放样例用于 M2.3。

## 交付边界

提交可重放的隔离试验、环境、实际差异与复核结论。此项仅验证现状，不能用旧构件结果替代正式验收。
