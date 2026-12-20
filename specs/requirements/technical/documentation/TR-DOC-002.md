---
schemaVersion: '1.0'
id: TR-DOC-002
type: technical
title: 构建与安装
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC2
components:
- docs/getting-started
- docs/deployment
dependsOn: []
---

# TR-DOC-002 · 构建与安装

## 范围

选择 Spark 运行线。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-002-01 构建与安装

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 选择 Spark 运行线。

**When** 核对文档和验证结果。

**Then** 可分线构建、校验并安装。禁止混用 Scala 包或宣称已发布。
