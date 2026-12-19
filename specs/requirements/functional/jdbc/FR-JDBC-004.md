---
schemaVersion: '1.0'
id: FR-JDBC-004
type: functional
title: PostgreSQL 批量写入
domain: JDBC
revision: 1
feature: FEAT-JDBC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q43
- Q67
dependsOn: []
components:
- connectors/jdbc
- common
---

# FR-JDBC-004 · PostgreSQL 批量写入

## 使用场景与规则

含空串、NULL、换行和精确金额的样本。用 COPY 导入隔离表并回读时，行值与源一致且空串区别于 NULL。某批字段超出目标精度时，报告失败范围，不把部分结果标成功。

## 范围

适用于 5.0.0 的数据库。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-JDBC-004-01 用 COPY 导入隔离表并回读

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

**Given** 含空串、NULL、换行和精确金额的样本。

**When** 用 COPY 导入隔离表并回读。

**Then** 行值与源一致且空串区别于 NULL。

### AC-FR-JDBC-004-02 某批字段超出目标精度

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

**Given** 含空串、NULL、换行和精确金额的样本。

**When** 某批字段超出目标精度。

**Then** 报告失败范围，不把部分结果标成功。
