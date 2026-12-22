---
schemaVersion: '1.0'
id: BUG-KAFKA-001
type: bug
title: Kafka 主动停流后继续生成批处理输出导致空指针
domain: KAFKA
revision: 1
targetVersion: 5.0.0
status: FIXED
severity: HIGH
reproducedBy:
- TC-KAFKA-001
affectedRequirements:
- FR-KAFKA-001
---

# BUG-KAFKA-001 · Kafka 主动停流后继续生成批处理输出导致空指针

## 复现环境与步骤

5.0.0-SNAPSHOT (4bd4330)，Spark 3.5.8、JDK 17、Kafka 3.9.2。向单分区输入写两条普通 text 消息，消费并写入输出 topic 后主动停止。

## 预期行为

查询成功停止，命令正常返回。目标故障仍需向上传播。

## 实测行为

流已停止，命令却进入 CommonUtils.genOutputSql 并因 dataset 为 null 调用 createTempView 失败。

## 影响和临时处置

旧版本可能被误判为失败并触发重复执行。重试前需核对输出和 checkpoint。

## 修复及回归

TASK-KAFKA-001 在流结束后直接返回。以 TC-KAFKA-001/002 的 JSON 样本在 Spark 3.5 复核。Spark 4.1 未验收。

[Q1 回归](../../reports/5.0.0/Q1/TASK-OBS-004.md) 3.5 两组通过，4.1 缺插件，保留 FIXED。
