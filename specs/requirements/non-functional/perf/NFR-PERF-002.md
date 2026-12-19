---
schemaVersion: '1.0'
id: NFR-PERF-002
type: non-functional
title: 数据库资源上限
domain: PERF
revision: 1
feature: FEAT-PERF
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q26
- Q68
dependsOn: []
components:
- core
---

# NFR-PERF-002 · 数据库资源上限

## 使用场景与规则

两个表并行及重试共享连接上限八。监测实际活跃连接及读写并发时，包括统计和重试在内总连接数不超过八。取消任务并重开时，旧许可释放，单一 Executor 不独占全局限额。

## 范围

适用于 5.0.0 的性能。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-PERF-002-01 监测实际活跃连接及读写并发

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

**Given** 两个表并行及重试共享连接上限八。

**When** 监测实际活跃连接及读写并发。

**Then** 包括统计和重试在内总连接数不超过八。

### AC-NFR-PERF-002-02 取消任务并重开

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

**Given** 两个表并行及重试共享连接上限八。

**When** 取消任务并重开。

**Then** 旧许可释放，单一 Executor 不独占全局限额。
