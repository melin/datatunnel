---
schemaVersion: '1.0'
id: BUG-OBS-002
type: bug
title: 同一会话并发写 Log 时毫秒级临时视图名称冲突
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

# BUG-OBS-002 · 同一会话并发写 Log 时毫秒级临时视图名称冲突

## 复现环境与步骤

5.0.0-SNAPSHOT，Spark 3.5.8、JDK 11。运行 `bash dev/risks/run.sh Metrics`，两个线程在同一个 SparkSession 同时启动 Hive → Log。此问题受线程时序影响。

## 预期行为

各查询可独立完成并报告指标。

## 实测行为

串行两次打印空数组，并发阶段抛出 TempTableAlreadyExistsException，冲突名称为 tdl_datatunnel_log_1797697078920。CommonUtils.genOutputSql 按目标类型及当前毫秒生成名称。

## 影响和临时处置

同会话并发命令可能在到达指标打印前失败。可暂时隔离会话。

## 修复及回归

与 TASK-OBS-002 同时发现。后续修复需验证并发视图名唯一、行集无串扰和异常清理。

[Q1 回归](../../reports/5.0.0/Q1/TASK-OBS-004.md) TASK-OBS-004 修复后四组通过，关闭此缺陷。
