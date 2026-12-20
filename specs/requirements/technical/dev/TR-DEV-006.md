---
schemaVersion: '1.0'
id: TR-DEV-006
type: technical
title: 分支生命周期
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV1
components:
- tools/requirements
dependsOn: []
---

# TR-DEV-006 · 分支生命周期

## 范围

主干切换和短分支清理。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DEV-006-01 分支生命周期

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 主干切换和短分支清理。

**When** 运行治理检查并核对对应规范。

**Then** 保留旧主干，仅允许删除已合入且无依赖的指定短分支。存在独有提交、脏工作树或主干验证未通过时拒绝清理。
