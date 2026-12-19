---
schemaVersion: '1.0'
id: NFR-COMPAT-002
type: non-functional
title: 原生 SQL 委托
domain: COMPAT
revision: 1
feature: FEAT-COMPAT
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q52
- Q62
- Q81
dependsOn: []
components:
- core
---

# NFR-COMPAT-002 · 原生 SQL 委托

## 使用场景与规则

同 Spark 版本有无扩展的两个 Session。执行普通 SELECT、WITH、DDL 与 DML时，返回一致行集和目标变化。提交非法原生 SQL时，保留原生错误位置。

## 范围

适用于 5.0.0 的兼容性。语义变更需显式迁移例外，不能只比较 SQL 文本。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-COMPAT-002-01 执行普通 SELECT、WITH、DDL 与 DML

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

**Given** 同 Spark 版本有无扩展的两个 Session。

**When** 执行普通 SELECT、WITH、DDL 与 DML。

**Then** 返回一致行集和目标变化。

### AC-NFR-COMPAT-002-02 提交非法原生 SQL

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

**Given** 同 Spark 版本有无扩展的两个 Session。

**When** 提交非法原生 SQL。

**Then** 保留原生错误位置。
