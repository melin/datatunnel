---
schemaVersion: '1.0'
id: FR-JDBC-002
type: functional
title: JDBC 查询与范围分片
domain: JDBC
revision: 1
feature: FEAT-JDBC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q43
- Q64
dependsOn: []
components:
- connectors/jdbc
- common
---

# FR-JDBC-002 · JDBC 查询与范围分片

## 使用场景与规则

包含断层、边界和 NULL 的整型分片列。执行带条件的并行读取并与单连接比较时，记录集合无遗漏和重复，业务谓词独立生效。改用自定义 query 且未配置分片时，单连接正确读取投影和过滤结果。

## 范围

适用于 5.0.0 的数据库。提交前拒绝二进制冲突，关闭连接后释放驱动资源。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-JDBC-002-01 执行带条件的并行读取并与单连接比较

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

**Given** 包含断层、边界和 NULL 的整型分片列。

**When** 执行带条件的并行读取并与单连接比较。

**Then** 记录集合无遗漏和重复，业务谓词独立生效。

### AC-FR-JDBC-002-02 改用自定义 query 且未配置分片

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

**Given** 包含断层、边界和 NULL 的整型分片列。

**When** 改用自定义 query 且未配置分片。

**Then** 单连接正确读取投影和过滤结果。
