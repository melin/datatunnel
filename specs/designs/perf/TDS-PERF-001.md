---
schemaVersion: '1.0'
id: TDS-PERF-001
type: design
title: 基准数据集
domain: PERF
revision: 1
status: REVIEWING
requirements:
- NFR-PERF-001
- TR-TEST-002
targetVersion: 5.0.0
references:
- docs/planning/10-performance.md
---

# TDS-PERF-001 · 基准数据集

## 设计边界

依据 [既有设计](../../../docs/planning/10-performance.md)。生成固定种子的窄表、宽表、倾斜表与文件树，冻结输入校验和与资源预算。

## 状态与失败

先核对结果再比较耗时，缓存冷热和源端连接峰值分开报告。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- NFR-PERF-001 · 在同一资源和保证下重复运行，核对记录规划 SQL、连接峰值、P95、吞吐及行集，区分冷热缓存。稳定回退超过百分之十时，触发调查并记录差异原因，缺基线不得报告提升。
- TR-TEST-002 · 分别复制文件和批量覆盖，核对输出清单、耗时和旧新行集可复核。减少一份目标文件时，正确性校验失败且该结果不作性能基线。
