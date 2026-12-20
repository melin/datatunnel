---
schemaVersion: '1.0'
id: TR-DEV-004
type: technical
title: 研发质量门禁
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DEV4
components:
- .githooks
dependsOn: []
---

# TR-DEV-004 · 研发质量门禁

## 范围

本地暂存区或拉取请求中的新增提交。适用于本仓库，禁止修改已发布历史或自动发布。

### AC-TR-DEV-004-01 研发质量门禁

```yaml
required: true
verification:
- integration
environments:
- host
```

**Given** 本地暂存区或拉取请求中的新增提交。

**When** 执行仓库钩子和持续集成检查。

**Then** 拒绝无效提交与规格，保留已有钩子，检查失败以非零状态退出。
