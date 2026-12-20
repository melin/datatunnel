---
schemaVersion: '1.0'
id: TR-DEV-010
type: technical
title: Codex 研发授权
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV5
components:
- tools/requirements
- .agents/skills/dt-branch
dependsOn: []
---

# TR-DEV-010 · Codex 研发授权

## 范围

已批准的工作包进入开发。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DEV-010-01 Codex 研发授权

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 已批准的工作包进入开发。

**When** 运行治理检查并核对对应规范。

**Then** 允许推送需求分支和创建草稿 PR，合并、保护设置和正式发行按专项授权。不得扩大到未授权分支、其他仓库或生产环境。
