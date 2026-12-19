---
schemaVersion: '1.0'
id: FR-JDBC-001
type: functional
title: Oracle 分片边界
domain: JDBC
revision: 1
feature: FEAT-JDBC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- R05
- Q64
dependsOn: []
components:
- connectors/jdbc
- common
---

# FR-JDBC-001 · Oracle 分片边界

## 使用场景与规则

相异 ROWID 哈希上下界和四个分片。读取全表并对照单连接结果时，使用实际最大值，键集相同且没有重复行。读取空表与单行表时，零行与一行均正确，无反向边界。

## 范围

适用于 5.0.0 的数据库。优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-JDBC-001-01 读取全表并对照单连接结果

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

**Given** 相异 ROWID 哈希上下界和四个分片。

**When** 读取全表并对照单连接结果。

**Then** 使用实际最大值，键集相同且没有重复行。

### AC-FR-JDBC-001-02 读取空表与单行表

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

**Given** 相异 ROWID 哈希上下界和四个分片。

**When** 读取空表与单行表。

**Then** 零行与一行均正确，无反向边界。
