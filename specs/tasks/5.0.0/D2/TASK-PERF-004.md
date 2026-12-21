---
schemaVersion: '1.0'
id: TASK-PERF-004
type: task
title: 复测冷启动并校验可比基线与中断恢复
domain: PERF
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- NFR-PERF-004
designs:
- TDS-PERF-002
criteria:
- AC-NFR-PERF-004-01
dependsOn:
- TASK-PERF-003
workPackage: D2.8
milestone: D2
components:
- dev/release
verification:
- benchmark
completion:
  commit: bf70f0831ca738ab06bea22d47cc222ee4c0ec8c
  report: specs/reports/5.0.0/D2/TASK-PERF-004.md
  expected: 样本可恢复，跨环境比较受控，四组启动观测可追溯
  actual: 800 个样本复算一致，9 组告警，追加 60 次诊断，A22 完整可比基线仍阻塞
---

# TASK-PERF-004 · 发行性能基线专项治理

对照主干构件复测 JDK 11 冷启动告警。每个计时样本落盘，恢复时核对环境与构件，禁止跨环境、跨构件拼接。以原始样本复算对照值，区分启动、构建和全量证据。未满 20 次不得给出 P95，完整验收按 A22 逐环境另行核实。

## 回归

覆盖中断与恢复、旧记录缺样、摘要和环境变化、统计边界及异常数据。只在临时目录或本地克隆执行，避免并发构建污染启动样本。
