---
schemaVersion: '1.0'
id: TR-RELEASE-001
type: technical
title: 三类发行物
domain: RELEASE
revision: 1
feature: FEAT-RELEASE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q10
- Q80
- Q85
dependsOn: []
components:
- assembly
---

# TR-RELEASE-001 · 三类发行物

## 使用场景与规则

同一提交构建的两个运行包及插件和 SDK。仅使用候选包在干净环境安装与查询时，指纹、许可证、二进制范围和 SDK 坐标完整。引入另一 Spark 构件时，安装检查拒绝冲突。

## 范围

适用于 5.0.0 的版本发布。安装仅使用候选包及声明的外部依赖，拒绝跨版本混装。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-RELEASE-001-01 仅使用候选包在干净环境安装与查询

```yaml
required: true
verification:
- end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 同一提交构建的两个运行包及插件和 SDK。

**When** 仅使用候选包在干净环境安装与查询。

**Then** 指纹、许可证、二进制范围和 SDK 坐标完整。

### AC-TR-RELEASE-001-02 引入另一 Spark 构件

```yaml
required: true
verification:
- end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 同一提交构建的两个运行包及插件和 SDK。

**When** 引入另一 Spark 构件。

**Then** 安装检查拒绝冲突。
