---
schemaVersion: '1.0'
id: BUG-COMMIT-001
type: bug
title: PostgreSQL 覆盖写入中断后旧键全部丢失并留下部分新数据
domain: COMMIT
revision: 1
targetVersion: 5.0.0
status: CLOSED
severity: BLOCKER
reproducedBy:
- TC-COMMIT-001
affectedRequirements:
- FR-COMMIT-002
---

# BUG-COMMIT-001 · PostgreSQL 覆盖写入中断后旧键全部丢失并留下部分新数据

## 复现环境与步骤

5.0.0-SNAPSHOT (4bd4330)，Spark 3.5.8、JDK 17。在 PostgreSQL 16 临时容器执行 `bash dev/risks/run.sh Overwrite`。建主键 1～10000、约束 id < 10003 与依赖视图，local[1] 顺序覆盖两个分区，第二个分区触发检查约束。

## 预期行为

保留旧键集及依赖，或在写前拒绝。

## 实测行为

写入报 target_id_check。视图、主键、检查约束仍在，旧键数 0，仅能查询到 10001 和 10002。

## 影响和临时处置

可能丢失整个旧表内容。避免在需保护旧数据的表使用该覆盖路径。

## 修复及回归

M5.4 TASK-COMMIT-001 修复后按 TC-COMMIT-001 反向核对保护行为。

[Q1 回归](../../reports/5.0.0/Q1/TASK-OBS-004.md) TASK-COMMIT-001 修复后四组通过，关闭此缺陷。
