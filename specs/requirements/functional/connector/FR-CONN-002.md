---
schemaVersion: '1.0'
id: FR-CONN-002
type: functional
title: 条件能力校验
domain: CONN
revision: 1
feature: FEAT-CONN
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q24
- Q42
dependsOn:
- FR-CONN-001
components:
- connectors
- common
---

# FR-CONN-002 · 条件能力校验

## 使用场景与规则

静态支持 UPSERT 且目标有唯一键。请求按唯一键更新时，返回可执行计划并保留键定义。移除唯一键再做预检时，明确拒绝该组合。

## 范围

适用于 5.0.0 的连接器体系。同名冲突输出双方，能力与实际键或目标版本不匹配则拒绝。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-CONN-002-01 请求按唯一键更新

```yaml
required: true
verification:
- integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 静态支持 UPSERT 且目标有唯一键。

**When** 请求按唯一键更新。

**Then** 返回可执行计划并保留键定义。

### AC-FR-CONN-002-02 移除唯一键再做预检

```yaml
required: true
verification:
- integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 静态支持 UPSERT 且目标有唯一键。

**When** 移除唯一键再做预检。

**Then** 明确拒绝该组合。
