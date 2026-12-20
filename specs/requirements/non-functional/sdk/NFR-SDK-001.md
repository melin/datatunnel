---
schemaVersion: '1.0'
id: NFR-SDK-001
type: non-functional
title: 纯 Java 模型
domain: SDK
revision: 1
feature: FEAT-SDK
approvalStatus: APPROVED
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q8
- Q77
dependsOn: []
components:
- sdk
- api
---

# NFR-SDK-001 · 纯 Java 模型

## 使用场景与规则

Java 11 外部示例仅依赖模型。创建任务并反序列化报告时，类路径没有 Spark、Scala、Hadoop。移除集群环境变量后再次运行时，仍能离线读取任务和报告。

## 范围

适用于 5.0.0 的开发接口。禁用运行句柄和 Spark 传递依赖，未知主版本拒绝。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-SDK-001-01 创建任务并反序列化报告

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** Java 11 外部示例仅依赖模型。

**When** 创建任务并反序列化报告。

**Then** 类路径没有 Spark、Scala、Hadoop。

### AC-NFR-SDK-001-02 移除集群环境变量后再次运行

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** Java 11 外部示例仅依赖模型。

**When** 移除集群环境变量后再次运行。

**Then** 仍能离线读取任务和报告。
