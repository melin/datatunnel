---
schemaVersion: '1.0'
id: TR-SPARK-002
type: technical
title: 命令与 Catalog 适配
domain: SPARK
revision: 1
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q7
- Q82
dependsOn: []
components:
- core
- common
---

# TR-SPARK-002 · 命令与 Catalog 适配

## 使用场景与规则

两个 Catalog 含同名表。用限定名执行扩展命令时，读取指定 Catalog 的表且扩展入口不变。访问不存在的 Catalog时，返回原始限定名错误，不回退到默认表。

## 范围

适用于 5.0.0 的版本适配。运行包只带一个适配器，错误分类与行列定位跨版本对照。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-SPARK-002-01 用限定名执行扩展命令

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

**Given** 两个 Catalog 含同名表。

**When** 用限定名执行扩展命令。

**Then** 读取指定 Catalog 的表且扩展入口不变。

### AC-TR-SPARK-002-02 访问不存在的 Catalog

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

**Given** 两个 Catalog 含同名表。

**When** 访问不存在的 Catalog。

**Then** 返回原始限定名错误，不回退到默认表。
