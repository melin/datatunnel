---
schemaVersion: '1.0'
id: FR-OBS-002
type: functional
title: 统一错误码与排障指南
domain: OBS
revision: 1
targetVersion: 5.0.0
feature: FEAT-OBS
approvalStatus: REVIEWING
priority: P1
origin: NEW
sources:
- Q100
dependsOn:
- FR-CLI-001
components:
- assembly
---

# FR-OBS-002 · 统一错误码与排障指南

## 使用场景与范围

在 5.0.0 候选包上使用 CLI 失败报告。沿用现有 SQL 和 JSON 协议，无 CDC、生产变更或自动发布。

## 验收标准

### AC-FR-OBS-002-01 CLI 失败报告

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 参数、依赖、执行和提交结果未知四类故障。

**When** CLI 失败报告。

**Then** 每类返回稳定错误码、阶段和中文指南索引，保持原退出码。

### AC-FR-OBS-002-02 注入带敏感参数的异常或未分类异常

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 参数、依赖、执行和提交结果未知四类故障。

**When** 注入带敏感参数的异常或未分类异常。

**Then** 输出脱敏通用错误，结果未知时明确禁止自动重试。
