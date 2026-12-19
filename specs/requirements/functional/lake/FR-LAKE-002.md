---
schemaVersion: '1.0'
id: FR-LAKE-002
type: functional
title: Iceberg 批量通路
domain: LAKE
revision: 1
feature: FEAT-LAKE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q45
- Q88
dependsOn: []
components:
- connectors
- common
---

# FR-LAKE-002 · Iceberg 批量通路

## 使用场景与规则

PostgreSQL 样本及隔离 Catalog。写入 Iceberg 并按限定名回读时，核对值及分区，Kafka 插件不作为前提。加载错误版本的 Runtime时，禁止混装并提示目标版本。

## 范围

适用于 5.0.0 的湖仓。保持 Kafka 原路径兼容，缺匹配 Runtime 明确标记未认证。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-LAKE-002-01 写入 Iceberg 并按限定名回读

```yaml
required: true
verification:
- integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** PostgreSQL 样本及隔离 Catalog。

**When** 写入 Iceberg 并按限定名回读。

**Then** 核对值及分区，Kafka 插件不作为前提。

### AC-FR-LAKE-002-02 加载错误版本的 Runtime

```yaml
required: true
verification:
- integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** PostgreSQL 样本及隔离 Catalog。

**When** 加载错误版本的 Runtime。

**Then** 禁止混装并提示目标版本。
