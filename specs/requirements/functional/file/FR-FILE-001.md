---
schemaVersion: '1.0'
id: FR-FILE-001
type: functional
title: 文件格式与路径
domain: FILE
revision: 1
feature: FEAT-FILE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q44
- Q52
dependsOn: []
components:
- connectors
- common
---

# FR-FILE-001 · 文件格式与路径

## 使用场景与规则

HDFS 和 S3 隔离目录及相同订单样本。分别以 CSV、Parquet 写入再读取时，行集、表头与旧 fileCount 行为可核对。选择未支持的存储格式组合时，拒绝执行且不留下成功标记。

## 范围

适用于 5.0.0 的文件集成。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-FILE-001-01 分别以 CSV、Parquet 写入再读取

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

**Given** HDFS 和 S3 隔离目录及相同订单样本。

**When** 分别以 CSV、Parquet 写入再读取。

**Then** 行集、表头与旧 fileCount 行为可核对。

### AC-FR-FILE-001-02 选择未支持的存储格式组合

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

**Given** HDFS 和 S3 隔离目录及相同订单样本。

**When** 选择未支持的存储格式组合。

**Then** 拒绝执行且不留下成功标记。
