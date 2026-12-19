---
schemaVersion: '1.0'
id: TR-BUILD-002
type: technical
title: 构建插件基线
domain: BUILD
revision: 1
feature: FEAT-BUILD
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q79
dependsOn: []
components:
- pom.xml
- assembly/pom.xml
---

# TR-BUILD-002 · 构建插件基线

## 使用场景与规则

同时包含 Java 和 Scala 的模块。执行 validate 和构建时，插件加载成功且源码差异为空。加入格式不合规的临时样本时，检查失败并指明文件，构建不自动重写。

## 范围

适用于 5.0.0 的工程构建。阻断回退到工作站预装父包，保留首次解析失败日志。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-BUILD-002-01 执行 validate 和构建

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 同时包含 Java 和 Scala 的模块。

**When** 执行 validate 和构建。

**Then** 插件加载成功且源码差异为空。

### AC-TR-BUILD-002-02 加入格式不合规的临时样本

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 同时包含 Java 和 Scala 的模块。

**When** 加入格式不合规的临时样本。

**Then** 检查失败并指明文件，构建不自动重写。
