---
schemaVersion: '1.0'
id: TR-SPARK-004
type: technical
title: 监听器版本边界
domain: SPARK
revision: 1
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: ENHANCED
sources:
- Q39
- Q77
- R04
dependsOn: []
components:
- core
- common
---

# TR-SPARK-004 · 监听器版本边界

## 使用场景与规则

两个同时执行的 Spark 作业。捕获 SQL Execution 与 Task 尝试时，运行与指标按唯一执行标识关联。重试同一分片时，不把失败尝试计为两次提交。

## 范围

适用于 5.0.0 的版本适配。运行包只带一个适配器，错误分类与行列定位跨版本对照。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-SPARK-004-01 捕获 SQL Execution 与 Task 尝试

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

**Given** 两个同时执行的 Spark 作业。

**When** 捕获 SQL Execution 与 Task 尝试。

**Then** 运行与指标按唯一执行标识关联。

### AC-TR-SPARK-004-02 重试同一分片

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

**Given** 两个同时执行的 Spark 作业。

**When** 重试同一分片。

**Then** 不把失败尝试计为两次提交。
