---
schemaVersion: '1.0'
id: TR-SDK-001
type: technical
title: 外部插件认证
domain: SDK
revision: 1
feature: FEAT-SDK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q46
- Q49
- Q51
dependsOn: []
components:
- api
---

# TR-SDK-001 · 外部插件认证

## 使用场景与规则

空白环境和外部最小 Source 工程。独立构建、离线安装并运行读取 TCK时，无需编译 Core，真实读到样本行。将仅读插件作为目标时，认证拒绝写入方向。

## 范围

适用于 5.0.0 的开发接口。空白环境安装，错误描述和缺依赖必须可诊断。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-SDK-001-01 独立构建、离线安装并运行读取 TCK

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

**Given** 空白环境和外部最小 Source 工程。

**When** 独立构建、离线安装并运行读取 TCK。

**Then** 无需编译 Core，真实读到样本行。

### AC-TR-SDK-001-02 将仅读插件作为目标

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

**Given** 空白环境和外部最小 Source 工程。

**When** 将仅读插件作为目标。

**Then** 认证拒绝写入方向。
