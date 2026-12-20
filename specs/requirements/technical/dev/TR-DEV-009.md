---
schemaVersion: '1.0'
id: TR-DEV-009
type: technical
title: 补丁回移与紧急修复
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV4
components:
- tools/requirements
dependsOn: []
---

# TR-DEV-009 · 补丁回移与紧急修复

## 范围

已批准的主干修复或紧急生产缺陷。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DEV-009-01 补丁回移与紧急修复

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 已批准的主干修复或紧急生产缺陷。

**When** 运行治理检查并核对对应规范。

**Then** 回移使用 cherry-pick -x 并保留 FRS 和原提交，紧急补丁从受影响版本单独建 PR 并向主干同步。拒绝无来源的回移或整条主干合入维护分支。
