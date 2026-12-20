---
schemaVersion: '1.0'
id: TR-DEV-008
type: technical
title: 统一合并门禁
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV3
components:
- tools/requirements
- .github/workflows
dependsOn: []
---

# TR-DEV-008 · 统一合并门禁

## 范围

PR、主干更新或手动验证。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DEV-008-01 统一合并门禁

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** PR、主干更新或手动验证。

**When** 运行治理检查并核对对应规范。

**Then** FRS 必跑，只有明确文档范围允许跳过 Spark，完整路径执行双 Spark 四环境及候选汇总。依赖失败、取消、意外跳过、未知计划必须阻断。
