---
schemaVersion: '1.0'
id: TDS-JOB-001
type: design
title: 无 Spark 模型
domain: JOB
revision: 1
status: REVIEWING
requirements:
- NFR-SDK-001
- FR-JOB-001
targetVersion: 5.0.0
references:
- docs/planning/04-architecture.md
---

# TDS-JOB-001 · 无 Spark 模型

## 设计边界

依据 [既有设计](../../../docs/planning/04-architecture.md)。以 Java 11 模型定义 JobSpec、SourceSpec、SinkSpec、Schema 与报告，引用保留未绑定形式。

## 状态与失败

禁用运行句柄和 Spark 传递依赖，未知主版本拒绝。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- NFR-SDK-001 · 创建任务并反序列化报告，核对类路径没有 Spark、Scala、Hadoop。移除集群环境变量后再次运行时，仍能离线读取任务和报告。
- FR-JOB-001 · 按协议序列化再加载，核对数组有序且布尔和数值不变，没有运行句柄。输入未知协议主版本时，报告实际版本和支持范围。
