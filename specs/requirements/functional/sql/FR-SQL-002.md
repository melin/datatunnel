---
schemaVersion: '1.0'
id: FR-SQL-002
type: functional
title: 字符串变换
domain: SQL
revision: 1
feature: FEAT-SQL
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q52
- Q57
dependsOn: []
components:
- core
- common
---

# FR-SQL-002 · 字符串变换

## 使用场景与规则

显式 sourceTempView 和带引号的过滤条件。执行历史 TRANSFORM时，返回过滤结果且不叠加自动列映射。缺少源视图名称时，写目标前给出兼容诊断。

## 范围

适用于 5.0.0 的SQL语法。区分普通 WITH 和扩展前缀，避免捕获全部语法异常后错误回退。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-SQL-002-01 执行历史 TRANSFORM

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

**Given** 显式 sourceTempView 和带引号的过滤条件。

**When** 执行历史 TRANSFORM。

**Then** 返回过滤结果且不叠加自动列映射。

### AC-FR-SQL-002-02 缺少源视图名称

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

**Given** 显式 sourceTempView 和带引号的过滤条件。

**When** 缺少源视图名称。

**Then** 写目标前给出兼容诊断。
