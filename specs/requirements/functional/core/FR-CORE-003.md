---
schemaVersion: '1.0'
id: FR-CORE-003
type: functional
title: Spark 表与调试输出
domain: CORE
revision: 1
feature: FEAT-CORE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q12
- Q83
dependsOn: []
components:
- core
---

# FR-CORE-003 · Spark 表与调试输出

## 使用场景与规则

临时 Catalog 表和仅写 Log。将 Hive 查询结果分别写入隔离表及 Log时，行集一致且 Log 描述只声明写入。将 Log 作为读取端时，按方向明确拒绝。

## 范围

适用于 5.0.0 的核心执行。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-CORE-003-01 将 Hive 查询结果分别写入隔离表及 Log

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

**Given** 临时 Catalog 表和仅写 Log。

**When** 将 Hive 查询结果分别写入隔离表及 Log。

**Then** 行集一致且 Log 描述只声明写入。

### AC-FR-CORE-003-02 将 Log 作为读取端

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

**Given** 临时 Catalog 表和仅写 Log。

**When** 将 Log 作为读取端。

**Then** 按方向明确拒绝。
