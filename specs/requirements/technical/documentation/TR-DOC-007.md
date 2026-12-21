---
schemaVersion: '1.0'
id: TR-DOC-007
type: technical
title: 文档质量门禁
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC7
components:
- .github/workflows
- dev/docs
dependsOn: []
---

# TR-DOC-007 · 文档质量门禁

## 范围

PR 修改文档或示例。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-007-01 文档质量门禁

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** PR 修改文档或示例。

**When** 核对文档和验证结果。

**Then** 检查链接、样例和生成一致性，执行相关矩阵。断链、漂移或敏感字面量阻断。
