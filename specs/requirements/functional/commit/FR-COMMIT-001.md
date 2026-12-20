---
schemaVersion: '1.0'
id: FR-COMMIT-001
type: functional
title: 安全覆盖发布
domain: COMMIT
revision: 1
feature: FEAT-COMMIT
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: ENHANCED
sources:
- Q24
- Q25
- R01
- F04
dependsOn:
- FR-CONN-002
components:
- connectors/jdbc
- common
constraints:
- NFR-REC-002
---

# FR-COMMIT-001 · 安全覆盖发布

## 使用场景与规则

一万行旧表和一万二千行新表。暂存核对成功后执行受保护切换时，只可见完整版本，保留依赖对象和发布凭证。写入一半中断、校验失败或目标版本变化时，旧内容与依赖不变，位点不前进，清理不删除恢复证据。

## 范围

适用于 5.1.0 的提交管理。核对或版本复检失败保留旧表，无法确认发布则按提交键核实。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-COMMIT-001-01 暂存核对成功后执行受保护切换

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

**Given** 一万行旧表和一万二千行新表。

**When** 暂存核对成功后执行受保护切换。

**Then** 只可见完整版本，保留依赖对象和发布凭证。

### AC-FR-COMMIT-001-02 写入一半中断、校验失败或目标版本变化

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

**Given** 一万行旧表和一万二千行新表。

**When** 写入一半中断、校验失败或目标版本变化。

**Then** 旧内容与依赖不变，位点不前进，清理不删除恢复证据。

### AC-FR-COMMIT-001-03 检查不具备原子发布能力的目标或不遵循版本指针的对象存储读者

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

**Given** 一万行旧表和一万二千行新表。

**When** 检查不具备原子发布能力的目标或不遵循版本指针的对象存储读者。

**Then** 预检拒绝且无数据写入，不降级为普通覆盖。

### AC-FR-COMMIT-001-04 在发布成功后丢弃回执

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

**Given** 一万行旧表和一万二千行新表。

**When** 在发布成功后丢弃回执。

**Then** 根据提交键查证，无法判断时停止自动覆盖并保留现场。

### AC-FR-COMMIT-001-05 使用空输入且源读取状态未知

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

**Given** 一万行旧表，源端中断后返回空数据集。

**When** 使用空输入且源读取状态未知。

**Then** 拒绝发布，旧表完整可见。

## 能力边界

上游读取成功且明确为空时，按已批准的空表策略处理。未确认输入完整性、发布确认丢失和目标并发修改必须分开报告。单表原子发布不承诺跨目标事务。

对 JDBC，核对原表索引、视图、引用外键、权限与表身份。对对象存储，所有消费者必须经受支持的版本指针读取。验收所用旧数据含稳定主键与金额列，同时核对内容与依赖，不能仅比较总行数。
