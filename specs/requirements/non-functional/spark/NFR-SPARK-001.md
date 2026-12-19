---
schemaVersion: '1.0'
id: NFR-SPARK-001
type: non-functional
title: 双版本运行矩阵
domain: SPARK
revision: 1
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q6
- Q89
- Q91
dependsOn: []
components:
- core
- common
---

# NFR-SPARK-001 · 双版本运行矩阵

## 使用场景与规则

同一提交生成的两套候选包。在各自两个 JDK 组合执行扩展查询和一次同步时，四个环境均产生相同预期键集和构件清单。遗漏任一组合时，核心认证保持未完成。

## 范围

适用于 5.0.0 的版本适配。记录 driver 和 executor 的构件标识，缺环境不能借用其他组合结果。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-SPARK-001-01 在各自两个 JDK 组合执行扩展查询和一次同步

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

**Given** 同一提交生成的两套候选包。

**When** 在各自两个 JDK 组合执行扩展查询和一次同步。

**Then** 四个环境均产生相同预期键集和构件清单。

### AC-NFR-SPARK-001-02 遗漏任一组合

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

**Given** 同一提交生成的两套候选包。

**When** 遗漏任一组合。

**Then** 核心认证保持未完成。
