---
schemaVersion: '1.0'
id: TR-DOC-006
type: technical
title: 可验证示例
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC6
components:
- examples
- docs/examples
- dev/docs
dependsOn: []
---

# TR-DOC-006 · 可验证示例

## 范围

读者运行样例。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-006-01 可验证示例

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 读者运行样例。

**When** 核对文档和验证结果。

**Then** 交付可复现数据、SQL、JSON、核对及清理步骤。外部场景未经执行不标通过。
