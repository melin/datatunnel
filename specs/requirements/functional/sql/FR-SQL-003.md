---
schemaVersion: '1.0'
id: FR-SQL-003
type: functional
title: 只读预检与计划
domain: SQL
revision: 1
feature: FEAT-SQL
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q27
- Q53
- Q60
dependsOn: []
components:
- core
- common
---

# FR-SQL-003 · 只读预检与计划

## 使用场景与规则

空白目标及已知位点。执行 VALIDATE 和 EXPLAIN时，报告能力、列差异和计划，目标和位点均未变。插件缺失或无法探测权限时，缺失插件时报错，未知权限不伪报通过。

## 范围

适用于 5.0.0 的SQL语法。只读入口禁止建表、写位点与回显密钥，缺插件在业务读取前失败。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-SQL-003-01 执行 VALIDATE 和 EXPLAIN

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

**Given** 空白目标及已知位点。

**When** 执行 VALIDATE 和 EXPLAIN。

**Then** 报告能力、列差异和计划，目标和位点均未变。

### AC-FR-SQL-003-02 插件缺失或无法探测权限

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

**Given** 空白目标及已知位点。

**When** 插件缺失或无法探测权限。

**Then** 缺失插件时报错，未知权限不伪报通过。
