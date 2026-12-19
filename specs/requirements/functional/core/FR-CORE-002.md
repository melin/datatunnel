---
schemaVersion: '1.0'
id: FR-CORE-002
type: functional
title: 参数与逻辑数据源
domain: CORE
revision: 1
feature: FEAT-CORE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q18
- Q59
dependsOn: []
components:
- core
---

# FR-CORE-002 · 参数与逻辑数据源

## 使用场景与规则

逻辑连接、运行参数和凭据引用。绑定类型化窗口并查看报告时，来源可定位且无凭据明文或二次替换。引用不存在的参数时，停止并报告参数路径。

## 范围

适用于 5.0.0 的核心执行。只读入口禁止建表、写位点与回显密钥，缺插件在业务读取前失败。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-CORE-002-01 绑定类型化窗口并查看报告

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

**Given** 逻辑连接、运行参数和凭据引用。

**When** 绑定类型化窗口并查看报告。

**Then** 来源可定位且无凭据明文或二次替换。

### AC-FR-CORE-002-02 引用不存在的参数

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

**Given** 逻辑连接、运行参数和凭据引用。

**When** 引用不存在的参数。

**Then** 停止并报告参数路径。
