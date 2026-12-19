---
schemaVersion: '1.0'
id: FR-INC-002
type: functional
title: 自增与复合位点
domain: INC
revision: 1
feature: FEAT-INC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q20
dependsOn:
- FR-STATE-001
components:
- core
---

# FR-INC-002 · 自增与复合位点

## 使用场景与规则

同一时间戳有跨页的多个稳定键。使用复合顺序和固定上界分页时，键不重不漏，自增策略排除已完成下界。不存在可稳定排序的复合键时，拒绝不确定分页并指出字段。

## 范围

适用于 5.1.0 的增量同步。结果未知时阻断接管，旧令牌不得覆盖新状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-INC-002-01 使用复合顺序和固定上界分页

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

**Given** 同一时间戳有跨页的多个稳定键。

**When** 使用复合顺序和固定上界分页。

**Then** 键不重不漏，自增策略排除已完成下界。

### AC-FR-INC-002-02 不存在可稳定排序的复合键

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

**Given** 同一时间戳有跨页的多个稳定键。

**When** 不存在可稳定排序的复合键。

**Then** 拒绝不确定分页并指出字段。
