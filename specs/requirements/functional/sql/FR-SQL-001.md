---
schemaVersion: '1.0'
id: FR-SQL-001
type: functional
title: 旧语法解析
domain: SQL
revision: 1
feature: FEAT-SQL
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q52
- Q62
dependsOn: []
components:
- core
- common
---

# FR-SQL-001 · 旧语法解析

## 使用场景与规则

带注释和嵌套 WITH 的 DATATUNNEL 语句。解析并执行旧 SOURCE 与 SINK时，等价投影及错误位置与语料一致。扩展语句中缺少右括号时，报告扩展语法位置，不回退掩盖错误。

## 范围

适用于 5.0.0 的SQL语法。区分普通 WITH 和扩展前缀，避免捕获全部语法异常后错误回退。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-SQL-001-01 解析并执行旧 SOURCE 与 SINK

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

**Given** 带注释和嵌套 WITH 的 DATATUNNEL 语句。

**When** 解析并执行旧 SOURCE 与 SINK。

**Then** 等价投影及错误位置与语料一致。

### AC-FR-SQL-001-02 扩展语句中缺少右括号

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

**Given** 带注释和嵌套 WITH 的 DATATUNNEL 语句。

**When** 扩展语句中缺少右括号。

**Then** 报告扩展语法位置，不回退掩盖错误。
