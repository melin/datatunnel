---
schemaVersion: '1.0'
id: TDS-PERF-002
type: design
title: 发行体积与启动基准
domain: PERF
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- NFR-PERF-004
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-PERF-002 · 发行体积与启动基准

## 接口与执行流程

固定机器、资源、输入及采样次数，冷暖分组，至少各 20 次，P95 取升序第 ceil(0.95n) 项。记录原始数据、散列和环境，区分网络耗时。无可比基线只登记首测。

## 验证边界

- AC-NFR-PERF-004-01 由 dev/release/assembly/cli 保证。采集包体、五条命令和六类构建时间并对照阈值，核对发布逐组统计，体积、启动超标及可比构建回退超过 20% 告警，夹带禁用依赖直接失败。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
