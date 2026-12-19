---
schemaVersion: '1.0'
id: FR-JDBC-005
type: functional
title: Oracle 与 SQL Server 认证
domain: JDBC
revision: 1
feature: FEAT-JDBC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q43
- Q88
dependsOn: []
components:
- connectors/jdbc
- common
---

# FR-JDBC-005 · Oracle 与 SQL Server 认证

## 使用场景与规则

两类独立目标含保留字和高精度列。通过各自方言读写再对照键值时，每一方向单列驱动与结果。任一方言不支持精度时，给出明确转换错误，不默默截断。

## 范围

适用于 5.0.0 的数据库。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-JDBC-005-01 通过各自方言读写再对照键值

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

**Given** 两类独立目标含保留字和高精度列。

**When** 通过各自方言读写再对照键值。

**Then** 每一方向单列驱动与结果。

### AC-FR-JDBC-005-02 任一方言不支持精度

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

**Given** 两类独立目标含保留字和高精度列。

**When** 任一方言不支持精度。

**Then** 给出明确转换错误，不默默截断。
