---
schemaVersion: '1.0'
id: TR-DOC-003
type: technical
title: 作业与语法手册
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC3
components:
- docs/sql
- docs/user-guide
- docs/development
- docs/reference
dependsOn: []
---

# TR-DOC-003 · 作业与语法手册

## 范围

用户选择执行入口。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-003-01 作业与语法手册

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 用户选择执行入口。

**When** 核对文档和验证结果。

**Then** 分开说明两类 SQL、JSON、CLI 和 SDK。不能把预检当作执行。
