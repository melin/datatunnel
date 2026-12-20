---
schemaVersion: '1.0'
id: TASK-SDK-001
type: task
title: 纯 Java 模型
domain: SDK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.1
requirements:
- NFR-SDK-001
designs:
- TDS-JOB-001
dependsOn: []
criteria:
- AC-NFR-SDK-001-01
- AC-NFR-SDK-001-02
components:
- sdk
- api
verification:
- build
completion:
  commit: 50c4595788547f5f9a8cd744b75295aed291540f
  report: specs/reports/5.0.0/M2/TASK-SDK-001.md
  expected: 创建任务并反序列化报告，核对类路径没有 Spark、Scala、Hadoop。移除集群环境变量后再次运行，核对仍能离线读取任务和报告
  actual: 独立模块只依赖 Jackson，清空环境后在 JDK 11 创建不可变任务并读取报告，拒绝运行句柄和明文口令
---

# TASK-SDK-001 · 纯 Java 模型

## 交付目标

统一执行内核。落实纯 Java 模型，起始检查范围为 `api`。以 Java 11 模型定义 JobSpec、SourceSpec、SinkSpec、Schema 与报告，引用保留未绑定形式。

## 实施边界

在隔离环境准备Java 11 外部示例仅依赖模型。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。禁用运行句柄和 Spark 传递依赖，未知主版本拒绝。不改变无关通路的兼容语义。

## 验收与交付

1. 创建任务并反序列化报告，核对类路径没有 Spark、Scala、Hadoop。
2. 移除集群环境变量后再次运行，核对仍能离线读取任务和报告。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
