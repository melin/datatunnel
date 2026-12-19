---
schemaVersion: '1.0'
id: TR-DEV-003
type: technical
title: Codex 需求驱动研发
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DEV3
components:
- AGENTS.md
dependsOn: []
---

# TR-DEV-003 · Codex 需求驱动研发

## 范围

用户明确授权的工作包。适用于本仓库，禁止修改已发布历史或自动发布。

### AC-TR-DEV-003-01 Codex 需求驱动研发

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** 用户明确授权的工作包。

**When** 执行开发、评审及交付。

**Then** 记录范围、风险、阻断和授权边界，禁止自行扩大范围或推送发布。
