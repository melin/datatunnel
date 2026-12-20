---
schemaVersion: '1.0'
id: TR-RELEASE-004
type: technical
title: 产品版本和标签
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-RELEASE
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV6
components:
- tools/requirements
dependsOn: []
---

# TR-RELEASE-004 · 产品版本和标签

## 范围

开发、候选与正式版本切换。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-RELEASE-004-01 产品版本和标签

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 开发、候选与正式版本切换。

**When** 运行治理检查并核对对应规范。

**Then** 按产品 SemVer 使用 SNAPSHOT 和带注释的 tag- 前缀，候选序号从 1 开始。拒绝版本不符、轻量标签、覆盖或复用已发布标签。
