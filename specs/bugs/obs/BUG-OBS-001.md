---
schemaVersion: '1.0'
id: BUG-OBS-001
type: bug
title: 同会话串行和并发执行均打印空指标数组
domain: OBS
revision: 1
targetVersion: 5.0.0
status: CLOSED
severity: HIGH
reproducedBy:
- TC-OBS-001
affectedRequirements:
- FR-OBS-001
---

# BUG-OBS-001 · 同会话串行和并发执行均打印空指标数组

## 复现环境与步骤

5.0.0-SNAPSHOT (4bd4330)，Spark 3.5.8、JDK 17。运行 `bash dev/risks/run.sh Metrics`。同一会话对 3 行及 11 行视图先串行再并发写 Log。

## 预期行为

报告有独立执行标识及可信读取量。

## 实测行为

四次 printMetrics 均为 []。监听器关联到的 SQL execution 依次为 4、8、14、15，实际提交量未知。

## 影响和临时处置

无法用该日志判断读取量、提交量或归属。不得解读为零行。

## 修复及回归

M2.3 按 TC-OBS-001 核对执行隔离、读取量和未知提交状态。

[Q1 回归](../../reports/5.0.0/Q1/TASK-OBS-004.md) TASK-OBS-004 修复后四组通过，关闭此缺陷。
