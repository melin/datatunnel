---
schemaVersion: '1.0'
id: TC-PERF-005
type: test
title: 启动和构建性能
domain: PERF
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-NFR-PERF-004-01
method: benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-PERF-005 · 启动和构建性能

## A22 前置

相同硬件和双线版本。

## 步骤

采集包体、五条命令和六类构建时间并对照阈值。

## 断言与证据

发布逐组统计，体积、启动超标及可比构建回退超过 20% 告警，夹带禁用依赖直接失败。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
