---
schemaVersion: '1.0'
id: FR-JDBC-003
type: functional
title: MySQL 批量写入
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

# FR-JDBC-003 · MySQL 批量写入

## 使用场景与规则

主键表含冲突键、引号及 Unicode 数据。分别按明确约定的批量与更新语义写入时，核对值和键，LOAD DATA 行为符合声明。要求纯 APPEND 但实现只支持 REPLACE时，禁止自动替换原行。

## 范围

适用于 5.0.0 的数据库。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-JDBC-003-01 分别按明确约定的批量与更新语义写入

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

**Given** 主键表含冲突键、引号及 Unicode 数据。

**When** 分别按明确约定的批量与更新语义写入。

**Then** 核对值和键，LOAD DATA 行为符合声明。

### AC-FR-JDBC-003-02 要求纯 APPEND 但实现只支持 REPLACE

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

**Given** 主键表含冲突键、引号及 Unicode 数据。

**When** 要求纯 APPEND 但实现只支持 REPLACE。

**Then** 禁止自动替换原行。
