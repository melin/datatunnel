---
schemaVersion: '1.0'
id: FR-CORE-001
type: functional
title: 运行身份隔离
domain: CORE
revision: 1
feature: FEAT-CORE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q31
- Q33
dependsOn: []
components:
- core
---

# FR-CORE-001 · 运行身份隔离

## 使用场景与规则

同一逻辑作业的两次执行。对其中一个表执行第二次尝试时，Job 和单元稳定，Run 区分两次，Attempt 递增。取消其中一次运行时，另一运行的临时视图、许可和事件不受污染。

## 范围

适用于 5.0.0 的核心执行。清理视图、缓存和连接，失败也产生终态，未确认写入数保持未知。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-CORE-001-01 对其中一个表执行第二次尝试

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

**Given** 同一逻辑作业的两次执行。

**When** 对其中一个表执行第二次尝试。

**Then** Job 和单元稳定，Run 区分两次，Attempt 递增。

### AC-FR-CORE-001-02 取消其中一次运行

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

**Given** 同一逻辑作业的两次执行。

**When** 取消其中一次运行。

**Then** 另一运行的临时视图、许可和事件不受污染。
