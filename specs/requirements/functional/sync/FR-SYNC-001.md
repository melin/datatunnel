---
schemaVersion: '1.0'
id: FR-SYNC-001
type: functional
title: 全量同步与历史分表合并
domain: SYNC
revision: 1
feature: FEAT-SYNC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q14
- Q19
- Q21
dependsOn: []
components:
- core
---

# FR-SYNC-001 · 全量同步与历史分表合并

## 使用场景与规则

两个同构订单分表使用正则匹配。全量读取并按旧语义合并到单一目标时，两表所有预期行出现且来源列可追溯。没有匹配表时，报空匹配，禁止把目标误清空。

## 范围

适用于 5.0.0 的同步模式。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-SYNC-001-01 全量读取并按旧语义合并到单一目标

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

**Given** 两个同构订单分表使用正则匹配。

**When** 全量读取并按旧语义合并到单一目标。

**Then** 两表所有预期行出现且来源列可追溯。

### AC-FR-SYNC-001-02 没有匹配表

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

**Given** 两个同构订单分表使用正则匹配。

**When** 没有匹配表。

**Then** 报空匹配，禁止把目标误清空。
