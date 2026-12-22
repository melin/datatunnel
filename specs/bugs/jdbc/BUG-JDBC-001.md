---
schemaVersion: '1.0'
id: BUG-JDBC-001
type: bug
title: Oracle ROWID 哈希上界读取最小值导致四分片退化为一个分片
domain: JDBC
revision: 1
targetVersion: 5.0.0
status: CLOSED
severity: HIGH
reproducedBy:
- TC-JDBC-001
affectedRequirements:
- FR-JDBC-001
---

# BUG-JDBC-001 · Oracle ROWID 哈希上界读取最小值导致四分片退化为一个分片

## 复现环境与步骤

在 Oracle Free 23 隔离用户中运行 `bash dev/risks/run.sh OracleBounds`。使用 5.0.0-SNAPSHOT (4bd4330)、Spark 3.5.8、JDK 17，40000 行，每片 10000 行。

## 预期行为

上下界取自同一张表实际的 ORA_HASH(ROWID) 范围，四个分区完整覆盖键集。

## 实测行为

单连接结果 251707～4294894721。旧版上下界均为 251707，计划分片数为 4，实际只有 1 个分区。40000 行均被读取。

## 影响和临时处置

可能导致并行读退化。此复现没有观察到行丢失。

## 修复及回归

TASK-JDBC-001 改读 max_value，聚合为 NULL 时清除两个旧边界。Spark 3.5 的 TC-JDBC-001/002 已通过，待 Spark 4.1 复核。

[Q1 回归](../../reports/5.0.0/Q1/TASK-OBS-004.md) TASK-JDBC-001 修复后四组通过，关闭此缺陷。
