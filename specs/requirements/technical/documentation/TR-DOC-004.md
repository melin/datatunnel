---
schemaVersion: '1.0'
id: TR-DOC-004
type: technical
title: 连接器指南
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC4
components:
- docs/connectors
- connectors
dependsOn: []
---

# TR-DOC-004 · 连接器指南

## 范围

遍历源码服务。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-004-01 连接器指南

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 遍历源码服务。

**When** 核对文档和验证结果。

**Then** 每个服务独立说明方向、选项、依赖、示例和风险。不将 SPI 当作认证。
