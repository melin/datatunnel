---
schemaVersion: '1.0'
id: TR-DOC-001
type: technical
title: 首页与历史迁移
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC1
components:
- README.md
- docs
- dev/compat
dependsOn: []
---

# TR-DOC-001 · 首页与历史迁移

## 范围

用户从仓库进入。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-001-01 首页与历史迁移

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 用户从仓库进入。

**When** 核对文档和验证结果。

**Then** 首页导航到当前版本，历史声明和回放不变。不保留旧版用户入口。
