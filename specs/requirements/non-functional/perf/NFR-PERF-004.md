---
schemaVersion: '1.0'
id: NFR-PERF-004
type: non-functional
title: 发行体积与启动基准
domain: PERF
revision: 1
targetVersion: 5.0.0
feature: FEAT-PERF
approvalStatus: REVIEWING
priority: P1
origin: NEW
sources:
- D2R5Q09
- D2R5Q10
- D2R5Q11
- CR-RELEASE-001
components:
- dev/release
- assembly
- cli
dependsOn:
- FR-CLI-009
---

# NFR-PERF-004 · 发行体积与启动基准

## 范围

- CLI 私有依赖 ≤15 MB、标准包 ≤150 MB 初期超限告警，禁止重复 Core 或夹带 Spark、Scala、Python。
- 固定环境冷暖 P95 参考 help 500ms、version 1s、plugins list 2s、doctor 3s、sql SELECT 1 15s，待基线。
- 冷构建、缓存、跳测、模块、离线和切换分别建基线，排除网络后回退超过 20% 告警。

### AC-NFR-PERF-004-01 启动和构建性能

```yaml
required: true
verification: [benchmark]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 相同硬件和双线版本。

**When** 采集包体、五条命令和六类构建时间并对照阈值。

**Then** 发布逐组统计，体积、启动超标及可比构建回退超过 20% 告警，夹带禁用依赖直接失败。
