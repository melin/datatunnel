---
schemaVersion: '1.0'
id: TR-DOC-005
type: technical
title: 连接器元数据
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC5
components:
- dev/docs
dependsOn: []
---

# TR-DOC-005 · 连接器元数据

## 范围

修改注册或参数。沿用产品双线兼容范围，不改变任务语义。

### AC-TR-DOC-005-01 连接器元数据

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 修改注册或参数。

**When** 核对文档和验证结果。

**Then** 按源码生成参数与双线快照矩阵，保留手写内容。缺页或生成区漂移拒绝通过。
