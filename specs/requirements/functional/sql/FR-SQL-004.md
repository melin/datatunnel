---
schemaVersion: '1.0'
id: FR-SQL-004
type: functional
title: 历史字段映射
domain: SQL
revision: 1
feature: FEAT-SQL
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q52
- Q56
dependsOn: []
components:
- core
- common
---

# FR-SQL-004 · 历史字段映射

## 使用场景与规则

两列异名且目标顺序调换的旧 SQL。执行位置映射及星号分支时，每列值和列序符合原语义。显式字段数不符且无星号时，拒绝写入并指明映射冲突。

## 范围

适用于 5.0.0 的SQL语法。语义变更需显式迁移例外，不能只比较 SQL 文本。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-SQL-004-01 执行位置映射及星号分支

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

**Given** 两列异名且目标顺序调换的旧 SQL。

**When** 执行位置映射及星号分支。

**Then** 每列值和列序符合原语义。

### AC-FR-SQL-004-02 显式字段数不符且无星号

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

**Given** 两列异名且目标顺序调换的旧 SQL。

**When** 显式字段数不符且无星号。

**Then** 拒绝写入并指明映射冲突。
