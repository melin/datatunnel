---
schemaVersion: '1.0'
id: TASK-PERF-003
type: task
title: 发行体积与启动基准
domain: PERF
revision: 1
targetVersion: 5.0.0
status: IN_PROGRESS
size: M
requirements:
- NFR-PERF-004
designs:
- TDS-PERF-002
criteria:
- AC-NFR-PERF-004-01
dependsOn:
- TASK-CLI-010
workPackage: D2.8
milestone: D2
components:
- dev/release
- assembly
- cli
verification:
- benchmark
---

# TASK-PERF-003 · 发行体积与启动基准

## D2-C 交付

固定机器、资源、输入及采样次数，冷暖分组，至少各 20 次，P95 取升序第 ceil(0.95n) 项。记录原始数据、散列和环境，区分网络耗时。无可比基线只登记首测。

## 回归

- A22 启动和构建性能。采集包体、五条命令和六类构建时间并对照阈值。预期发布逐组统计，体积、启动超标及可比构建回退超过 20% 告警，夹带禁用依赖直接失败。
