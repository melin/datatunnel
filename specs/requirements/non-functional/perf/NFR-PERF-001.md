---
schemaVersion: '1.0'
id: NFR-PERF-001
type: non-functional
title: 规划与传输基准
domain: PERF
revision: 1
feature: FEAT-PERF
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: ENHANCED
sources:
- Q65
- Q74
- R06
dependsOn: []
components:
- core
---

# NFR-PERF-001 · 规划与传输基准

## 使用场景与规则

固定种子的百万行窄表及倾斜宽表。在同一资源和保证下重复运行时，记录规划 SQL、连接峰值、P95、吞吐及行集，区分冷热缓存。稳定回退超过百分之十时，触发调查并记录差异原因，缺基线不得报告提升。

## 范围

适用于 5.0.0 的性能。先核对结果再比较耗时，缓存冷热和源端连接峰值分开报告。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-PERF-001-01 在同一资源和保证下重复运行

```yaml
required: true
verification:
- benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 固定种子的百万行窄表及倾斜宽表。

**When** 在同一资源和保证下重复运行。

**Then** 记录规划 SQL、连接峰值、P95、吞吐及行集，区分冷热缓存。

### AC-NFR-PERF-001-02 稳定回退超过百分之十

```yaml
required: true
verification:
- benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 固定种子的百万行窄表及倾斜宽表。

**When** 稳定回退超过百分之十。

**Then** 触发调查并记录差异原因，缺基线不得报告提升。
