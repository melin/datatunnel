---
schemaVersion: '1.0'
id: FR-KAFKA-002
type: functional
title: 微批重放边界
domain: KAFKA
revision: 1
feature: FEAT-KAFKA
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- R02
- Q28
- F07
dependsOn: []
components:
- connectors/kafka
---

# FR-KAFKA-002 · 微批重放边界

## 使用场景与规则

同批含相同键两个值的普通消息。按已声明的保证重放同批时，实际重复与选值符合声明，未声明顺序时不声称保留最新值。请求未认证的一次提交保证时，执行前拒绝，保留原 checkpoint。

## 范围

适用于 5.0.0 的消息同步。优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-KAFKA-002-01 按已声明的保证重放同批

```yaml
required: true
verification:
- fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 同批含相同键两个值的普通消息。

**When** 按已声明的保证重放同批。

**Then** 实际重复与选值符合声明，未声明顺序时不声称保留最新值。

### AC-FR-KAFKA-002-02 请求未认证的一次提交保证

```yaml
required: true
verification:
- fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 同批含相同键两个值的普通消息。

**When** 请求未认证的一次提交保证。

**Then** 执行前拒绝，保留原 checkpoint。
