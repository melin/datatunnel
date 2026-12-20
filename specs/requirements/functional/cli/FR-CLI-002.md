---
schemaVersion: '1.0'
id: FR-CLI-002
type: functional
title: 运行环境诊断
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- Q96
dependsOn:
- TR-RELEASE-001
components:
- assembly
---

# FR-CLI-002 · 运行环境诊断

## 使用场景与范围

在 5.0.0 候选包上使用 doctor。沿用现有 SQL 和 JSON 协议，无 CDC、生产变更或自动发布。

## 验收标准

### AC-FR-CLI-002-01 doctor

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 一套完整离线包和声明的 Spark 环境。

**When** doctor。

**Then** 列出 JDK、Spark、Scala、目录权限及插件依赖检查，全部满足时退出零。

### AC-FR-CLI-002-02 移除依赖或混入另一 Scala 二进制

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 一套完整离线包和声明的 Spark 环境。

**When** 移除依赖或混入另一 Scala 二进制。

**Then** 指出失败项、期望版本和修复动作，退出非零且不发起作业。
