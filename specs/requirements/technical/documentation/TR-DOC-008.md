---
schemaVersion: '1.0'
id: TR-DOC-008
type: technical
title: 研发文档同步
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC8
components:
- AGENTS.md
- .agents/skills
- specs/governance
dependsOn: []
---

# TR-DOC-008 · 研发文档同步

## 范围

开发与评审用户可见改动。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-008-01 研发文档同步

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 开发与评审用户可见改动。

**When** 核对文档和验证结果。

**Then** 研发约定和完成定义要求同步文档与验证。禁止仅刷新日期代替验证。
