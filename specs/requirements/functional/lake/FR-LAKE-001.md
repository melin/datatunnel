---
schemaVersion: '1.0'
id: FR-LAKE-001
type: functional
title: Paimon 批量通路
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

# FR-LAKE-001 · Paimon 批量通路

## 使用场景与规则

MySQL 样本含主键、金额和时间戳。写入隔离 Paimon 表再经 Spark 回写 JDBC时，往返主键集合与金额精度一致。缺匹配 Paimon Runtime时，写入前指出缺口。

## 范围

适用于 5.0.0 的湖仓。保持 Kafka 原路径兼容，缺匹配 Runtime 明确标记未认证。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-LAKE-001-01 写入隔离 Paimon 表再经 Spark 回写 JDBC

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

**Given** MySQL 样本含主键、金额和时间戳。

**When** 写入隔离 Paimon 表再经 Spark 回写 JDBC。

**Then** 往返主键集合与金额精度一致。

### AC-FR-LAKE-001-02 缺匹配 Paimon Runtime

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

**Given** MySQL 样本含主键、金额和时间戳。

**When** 缺匹配 Paimon Runtime。

**Then** 写入前指出缺口。
