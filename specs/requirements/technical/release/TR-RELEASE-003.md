---
schemaVersion: '1.0'
id: TR-RELEASE-003
type: technical
title: GitHub Actions 候选发行物构建
domain: RELEASE
revision: 1
targetVersion: 5.0.0
feature: FEAT-RELEASE
approvalStatus: REVIEWING
priority: P1
origin: NEW
sources:
- Q101
dependsOn:
- TR-RELEASE-001
components:
- .github/workflows
- assembly
---

# TR-RELEASE-003 · GitHub Actions 候选发行物构建

## 使用场景与范围

在 5.0.0 候选包上使用 手动触发候选构建。沿用现有 SQL 和 JSON 协议，无 CDC、生产变更或自动发布。

## 验收标准

### AC-TR-RELEASE-003-01 手动触发候选构建

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 指定同一提交的两套运行包和 SDK。

**When** 手动触发候选构建。

**Then** 上传带提交标识的 Runtime、独立 ZIP、SDK、摘要、许可和构建报告供下载。

### AC-TR-RELEASE-003-02 任一构建失败、摘要不符或混入跨线依赖

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 指定同一提交的两套运行包和 SDK。

**When** 任一构建失败、摘要不符或混入跨线依赖。

**Then** 阻止候选集合通过，保留诊断，不创建标签或发布 Release。
