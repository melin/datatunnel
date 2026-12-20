---
schemaVersion: '1.0'
id: TR-DEV-005
type: technical
title: 规格与研发报告一致性
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DEV5
components:
- specs
dependsOn: []
---

# TR-DEV-005 · 规格与研发报告一致性

## 范围

任务完成并记录真实执行结果。适用于本仓库，禁止修改已发布历史或自动发布。

### AC-TR-DEV-005-01 规格与研发报告一致性

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** 任务完成并记录真实执行结果。

**When** 查询阶段进度并重新生成追溯报告。

**Then** 进度与任务一致，完成记录可定位，未执行检查不计通过，治理范围独立于产品版本。
