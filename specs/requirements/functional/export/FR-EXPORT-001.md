---
schemaVersion: '1.0'
id: FR-EXPORT-001
type: functional
title: 导出格式兼容
domain: EXPORT
revision: 1
feature: FEAT-EXPORT
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q52
- Q89
dependsOn: []
components:
- core
---

# FR-EXPORT-001 · 导出格式兼容

## 使用场景与规则

固定有序小表及独立输出目录。分别执行 CSV、JSON、TXT、XLSX 导出并独立解析时，各格式行数、字段值和表头符合配置。提供不支持的后缀时，给出格式错误并保留既有文件。

## 范围

适用于 5.0.0 的数据导出。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-EXPORT-001-01 分别执行 CSV、JSON、TXT、XLSX 导出并独立解析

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

**Given** 固定有序小表及独立输出目录。

**When** 分别执行 CSV、JSON、TXT、XLSX 导出并独立解析。

**Then** 各格式行数、字段值和表头符合配置。

### AC-FR-EXPORT-001-02 提供不支持的后缀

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

**Given** 固定有序小表及独立输出目录。

**When** 提供不支持的后缀。

**Then** 给出格式错误并保留既有文件。
