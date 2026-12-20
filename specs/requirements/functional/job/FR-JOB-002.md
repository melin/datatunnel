---
schemaVersion: '1.0'
id: FR-JOB-002
type: functional
title: 三入口等价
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
dependsOn:
- FR-JOB-001
components:
- sdk
- core
- dev/spark/JobChecks.java
- dev/spark/check-orders.sh
- api
- common
---

# FR-JOB-002 · 三入口等价

## 使用场景与规则

同一订单行集和空白隔离目标。分别由 SQL、JSON、Builder 提交时，规范化计划与最终键值集合一致。某入口传递类型错误的选项时，在写入前指出参数路径和要求类型。

## 范围

适用于 5.0.0 的作业模型。同作用域冲突在绑定前定位，旧覆盖语义先走兼容检查。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-JOB-002-01 分别由 SQL、JSON、Builder 提交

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

**Given** 同一订单行集和空白隔离目标。

**When** 分别由 SQL、JSON、Builder 提交。

**Then** 规范化计划与最终键值集合一致。

### AC-FR-JOB-002-02 某入口传递类型错误的选项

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

**Given** 同一订单行集和空白隔离目标。

**When** 某入口传递类型错误的选项。

**Then** 在写入前指出参数路径和要求类型。
