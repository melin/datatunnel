---
schemaVersion: '1.0'
id: TASK-PERF-001
type: task
title: 规划与传输基准
domain: PERF
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.4
requirements:
- NFR-PERF-001
designs:
- TDS-PERF-001
- TDS-TEST-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-NFR-PERF-001-01
- AC-NFR-PERF-001-02
components:
- core
verification:
- benchmark
completion:
  commit: e72497c931fe353a72b9e984214bcda020961e23
  report: specs/reports/5.0.0/M0/TASK-PERF-001.md
  expected: 行集精确一致，记录资源与冷热轮次，持续超过 10% 回退要求调查
  actual: 两个 JDK 各 8 轮，百万行窄表、倾斜宽表每轮错误行数为 0。每次运行记录 8 条聚合执行，数据库峰值均为 4 个连接。四项单测通过。用 JDK 17 窄表实测行速除以 0.89 模拟历史值，触发 INVESTIGATE，退出码
    2
---

# TASK-PERF-001 · 规划与传输基准

## 交付目标

冻结基线。落实规划与传输基准，起始检查范围为 `core`。生成固定种子的窄表、宽表、倾斜表与文件树，冻结输入校验和与资源预算。

## 实施边界

在隔离环境准备固定种子的百万行窄表及倾斜宽表。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。先核对结果再比较耗时，缓存冷热和源端连接峰值分开报告。不改变无关通路的兼容语义。

## 验收与交付

1. 在同一资源和保证下重复运行，核对记录规划 SQL、连接峰值、P95、吞吐及行集，区分冷热缓存。
2. 稳定回退超过百分之十，核对触发调查并记录差异原因，缺基线不得报告提升。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
