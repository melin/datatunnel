---
schemaVersion: '1.0'
id: FR-CLI-004
type: functional
title: 发行版本识别
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- Q98
dependsOn:
- TR-RELEASE-001
components:
- assembly
---

# FR-CLI-004 · 发行版本识别

## 使用场景与范围

在 5.0.0 候选包上使用 version。沿用现有 SQL 和 JSON 协议，无 CDC、生产变更或自动发布。

## 验收标准

### AC-FR-CLI-004-01 version

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 两条运行线同一提交生成的包。

**When** version。

**Then** 输出产品版本、提交、Spark 和 Scala 版本以及当前 Java 版本，与清单一致。

### AC-FR-CLI-004-02 移除清单或交换两条线的清单

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 两条运行线同一提交生成的包。

**When** 移除清单或交换两条线的清单。

**Then** 返回非零并指出缺失或冲突，不猜测构建身份。
