---
schemaVersion: '1.0'
id: FR-STATE-001
type: functional
title: 持久化位点互斥
domain: STATE
revision: 1
feature: FEAT-STATE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q30
- Q34
- F06
dependsOn: []
components:
- core
---

# FR-STATE-001 · 持久化位点互斥

## 使用场景与规则

同一作业单元与两个独立实例。文件和 JDBC 后端分别竞争同一租约时，最多一个发布者，版本条件更新保持单调。旧实例失去租约后恢复时，旧令牌不能发布，无法隔离时禁止自动接管。

## 范围

适用于 5.1.0 的状态管理。结果未知时阻断接管，旧令牌不得覆盖新状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-STATE-001-01 文件和 JDBC 后端分别竞争同一租约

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

**Given** 同一作业单元与两个独立实例。

**When** 文件和 JDBC 后端分别竞争同一租约。

**Then** 最多一个发布者，版本条件更新保持单调。

### AC-FR-STATE-001-02 旧实例失去租约后恢复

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

**Given** 同一作业单元与两个独立实例。

**When** 旧实例失去租约后恢复。

**Then** 旧令牌不能发布，无法隔离时禁止自动接管。
