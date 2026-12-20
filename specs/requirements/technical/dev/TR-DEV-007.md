---
schemaVersion: '1.0'
id: TR-DEV-007
type: technical
title: 纯合并提交追溯
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- GOV2
components:
- tools/requirements
dependsOn: []
---

# TR-DEV-007 · 纯合并提交追溯

## 范围

暂存区或历史中出现合并。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DEV-007-01 纯合并提交追溯

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 暂存区或历史中出现合并。

**When** 运行治理检查并核对对应规范。

**Then** 双亲、首亲在次亲历史中且树等于次亲时，保留中文标题和 Refs 校验，沿历史检查原始提交。单亲伪装、额外修改、分叉及多亲不得豁免实现字段。
