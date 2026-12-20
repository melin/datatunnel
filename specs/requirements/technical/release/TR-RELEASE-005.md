---
schemaVersion: '1.0'
id: TR-RELEASE-005
type: technical
title: 版本支持与构件推广
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-RELEASE
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV7
components:
- tools/requirements
dependsOn: []
---

# TR-RELEASE-005 · 版本支持与构件推广

## 范围

已冻结候选集合待推广。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-RELEASE-005-01 版本支持与构件推广

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 已冻结候选集合待推广。

**When** 运行治理检查并核对对应规范。

**Then** 按大版本区分活跃、维护、安全和停止支持，GA 与候选绑定同一提交和双线构件摘要。拒绝 SNAPSHOT、缺失版本线、摘要或提交改变的推广。
