---
schemaVersion: '1.0'
id: NFR-COMPAT-001
type: non-functional
title: 字节码与依赖兼容
domain: COMPAT
revision: 1
feature: FEAT-COMPAT
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q6
- Q78
- Q79
dependsOn: []
components:
- core
---

# NFR-COMPAT-001 · 字节码与依赖兼容

## 使用场景与规则

公共模块、Scala 插件及两套发行依赖。扫描最终类路径及实际字节码时，公共模块和存量线兼容 Java 11，主力线兼容 Java 17。注入不匹配 Scala 后缀或高版本类时，构建检查报告冲突坐标。

## 范围

适用于 5.0.0 的兼容性。在 validate 拒绝组合冲突，检查产物类路径和字节码。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-COMPAT-001-01 扫描最终类路径及实际字节码

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 公共模块、Scala 插件及两套发行依赖。

**When** 扫描最终类路径及实际字节码。

**Then** 公共模块和存量线兼容 Java 11，主力线兼容 Java 17。

### AC-NFR-COMPAT-001-02 注入不匹配 Scala 后缀或高版本类

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 公共模块、Scala 插件及两套发行依赖。

**When** 注入不匹配 Scala 后缀或高版本类。

**Then** 构建检查报告冲突坐标。
