---
schemaVersion: '1.0'
id: FR-OBS-001
type: functional
title: 执行报告
domain: OBS
revision: 1
feature: FEAT-OBS
approvalStatus: APPROVED
priority: P0
targetVersion: 5.0.0
origin: ENHANCED
sources:
- Q39
- R04
dependsOn: []
components:
- sdk
- dev/spark/ReportChecks.java
- core
---

# FR-OBS-001 · 执行报告

## 使用场景与规则

同一 Session 并发读取两张不同大小的表。依次收集运行事件和终态时，每份报告含独立执行标识和可核实的读取指标。目标未返回已提交行数时，报告明确未知而非伪造零或空成功。

## 范围

适用于 5.0.0 的可观测性。清理视图、缓存和连接，失败也产生终态，未确认写入数保持未知。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-OBS-001-01 依次收集运行事件和终态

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

**Given** 同一 Session 并发读取两张不同大小的表。

**When** 依次收集运行事件和终态。

**Then** 每份报告含独立执行标识和可核实的读取指标。

### AC-FR-OBS-001-02 目标未返回已提交行数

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

**Given** 同一 Session 并发读取两张不同大小的表。

**When** 目标未返回已提交行数。

**Then** 报告明确未知而非伪造零或空成功。
