---
schemaVersion: '1.0'
id: TR-SPARK-003
type: technical
title: JDBC 异常签名适配
domain: SPARK
revision: 1
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q7
- Q43
dependsOn: []
components:
- core
- common
---

# TR-SPARK-003 · JDBC 异常签名适配

## 使用场景与规则

Kingbase 方言及约束冲突样例。分别触发两参和五参异常分类路径时，保留 SQLState 和相同错误类别。模拟不可重试的约束异常时，不会归类为瞬时网络错误。

## 范围

适用于 5.0.0 的版本适配。运行包只带一个适配器，错误分类与行列定位跨版本对照。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-SPARK-003-01 分别触发两参和五参异常分类路径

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

**Given** Kingbase 方言及约束冲突样例。

**When** 分别触发两参和五参异常分类路径。

**Then** 保留 SQLState 和相同错误类别。

### AC-TR-SPARK-003-02 模拟不可重试的约束异常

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

**Given** Kingbase 方言及约束冲突样例。

**When** 模拟不可重试的约束异常。

**Then** 不会归类为瞬时网络错误。
