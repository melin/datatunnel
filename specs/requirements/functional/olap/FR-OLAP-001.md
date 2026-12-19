---
schemaVersion: '1.0'
id: FR-OLAP-001
type: functional
title: 分析库专用读写
domain: OLAP
revision: 1
feature: FEAT-OLAP
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q50
- Q88
dependsOn: []
components:
- connectors
- common
---

# FR-OLAP-001 · 分析库专用读写

## 使用场景与规则

Doris 与 StarRocks 各自匹配的插件。分别执行批量导入和读取时，按数据库和方向保留各自核对结果。一端导入报告失败时，仅失败组合阻断且不得借另一端认证。

## 范围

适用于 5.0.0 的分析数据库。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-OLAP-001-01 分别执行批量导入和读取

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

**Given** Doris 与 StarRocks 各自匹配的插件。

**When** 分别执行批量导入和读取。

**Then** 按数据库和方向保留各自核对结果。

### AC-FR-OLAP-001-02 一端导入报告失败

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

**Given** Doris 与 StarRocks 各自匹配的插件。

**When** 一端导入报告失败。

**Then** 仅失败组合阻断且不得借另一端认证。
