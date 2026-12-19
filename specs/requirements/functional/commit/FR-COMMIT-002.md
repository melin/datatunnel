---
schemaVersion: '1.0'
id: FR-COMMIT-002
type: functional
title: 首版覆盖保护
domain: COMMIT
revision: 1
feature: FEAT-COMMIT
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: ENHANCED
sources:
- Q15
- Q25
- R01
- F04
dependsOn: []
components:
- connectors/jdbc
- common
---

# FR-COMMIT-002 · 首版覆盖保护

## 使用场景与规则

目标含一万行旧数据与依赖对象。在新数据首分片后中断时，旧表内容与依赖保留，或不安全路径已在首次写前拒绝。要求无法提供的安全模式时，明确拒绝且不回退普通覆盖。

## 范围

适用于 5.0.0 的提交管理。未知提交保留证据并停止，5.0 不承诺跨重启位点补记。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-COMMIT-002-01 在新数据首分片后中断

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

**Given** 目标含一万行旧数据与依赖对象。

**When** 在新数据首分片后中断。

**Then** 旧表内容与依赖保留，或不安全路径已在首次写前拒绝。

### AC-FR-COMMIT-002-02 要求无法提供的安全模式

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

**Given** 目标含一万行旧数据与依赖对象。

**When** 要求无法提供的安全模式。

**Then** 明确拒绝且不回退普通覆盖。
