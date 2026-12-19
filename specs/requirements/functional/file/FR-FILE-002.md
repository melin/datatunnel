---
schemaVersion: '1.0'
id: FR-FILE-002
type: functional
title: 对象存储别名
domain: FILE
revision: 1
feature: FEAT-FILE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q44
- Q88
dependsOn: []
components:
- connectors
- common
---

# FR-FILE-002 · 对象存储别名

## 使用场景与规则

OSS、MinIO 各自隔离桶和相同键名。通过别名写入后按同端点读取时，清单一致，配置不串用。使用未配置端点时，不回退向另一个存储写入。

## 范围

适用于 5.0.0 的文件集成。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-FILE-002-01 通过别名写入后按同端点读取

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

**Given** OSS、MinIO 各自隔离桶和相同键名。

**When** 通过别名写入后按同端点读取。

**Then** 清单一致，配置不串用。

### AC-FR-FILE-002-02 使用未配置端点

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

**Given** OSS、MinIO 各自隔离桶和相同键名。

**When** 使用未配置端点。

**Then** 不回退向另一个存储写入。
