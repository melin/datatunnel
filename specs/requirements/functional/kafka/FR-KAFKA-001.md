---
schemaVersion: '1.0'
id: FR-KAFKA-001
type: functional
title: 普通消息流停止
domain: KAFKA
revision: 1
feature: FEAT-KAFKA
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- R03
- Q28
dependsOn: []
components:
- connectors/kafka
---

# FR-KAFKA-001 · 普通消息流停止

## 使用场景与规则

独立 topic、隔离 checkpoint 和 JSON 样本。启动后等一批完成并主动停止时，停止原因为正常且无空对象异常。注入目标不可用时，保留真实异常并返回失败。

## 范围

适用于 5.0.0 的消息同步。优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-KAFKA-001-01 启动后等一批完成并主动停止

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

**Given** 独立 topic、隔离 checkpoint 和 JSON 样本。

**When** 启动后等一批完成并主动停止。

**Then** 停止原因为正常且无空对象异常。

### AC-FR-KAFKA-001-02 注入目标不可用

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

**Given** 独立 topic、隔离 checkpoint 和 JSON 样本。

**When** 注入目标不可用。

**Then** 保留真实异常并返回失败。
