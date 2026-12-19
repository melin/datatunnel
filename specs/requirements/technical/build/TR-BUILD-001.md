---
schemaVersion: '1.0'
id: TR-BUILD-001
type: technical
title: 父工程解析
domain: BUILD
revision: 1
feature: FEAT-BUILD
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q75
- Q79
dependsOn: []
components:
- pom.xml
- assembly/pom.xml
---

# TR-BUILD-001 · 父工程解析

## 使用场景与规则

空 Maven 本地仓库和全新检出。解析根项目与子模块 effective POM 时，父版本和来源一致，保留插件版本清单。改用第二个全空的隔离缓存重建时，仍能从检出与声明仓库构建。

## 范围

适用于 5.0.0 的工程构建。阻断回退到工作站预装父包，保留首次解析失败日志。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-BUILD-001-01 解析根项目与子模块 effective POM

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 空 Maven 本地仓库和全新检出。

**When** 解析根项目与子模块 effective POM。

**Then** 父版本和来源一致，保留插件版本清单。

### AC-TR-BUILD-001-02 改用第二个全空的隔离缓存重建

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 空 Maven 本地仓库和全新检出。

**When** 改用第二个全空的隔离缓存重建。

**Then** 仍能从检出与声明仓库构建。
