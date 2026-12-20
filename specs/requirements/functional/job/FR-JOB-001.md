---
schemaVersion: '1.0'
id: FR-JOB-001
type: functional
title: 任务协议版本
domain: JOB
revision: 1
feature: FEAT-JOB
approvalStatus: APPROVED
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q16
- Q55
dependsOn: []
components:
- sdk
- api
- common
---

# FR-JOB-001 · 任务协议版本

## 使用场景与规则

含两个有序字段及逻辑数据源的 JobSpec。按协议序列化再加载时，数组有序且布尔和数值不变，没有运行句柄。输入未知协议主版本时，报告实际版本和支持范围。

## 范围

适用于 5.0.0 的作业模型。禁用运行句柄和 Spark 传递依赖，未知主版本拒绝。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-JOB-001-01 按协议序列化再加载

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 含两个有序字段及逻辑数据源的 JobSpec。

**When** 按协议序列化再加载。

**Then** 数组有序且布尔和数值不变，没有运行句柄。

### AC-FR-JOB-001-02 输入未知协议主版本

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 含两个有序字段及逻辑数据源的 JobSpec。

**When** 输入未知协议主版本。

**Then** 报告实际版本和支持范围。
