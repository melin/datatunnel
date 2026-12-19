---
schemaVersion: '1.0'
id: TR-TEST-002
type: technical
title: 文件与覆盖基准
domain: TEST
revision: 1
feature: FEAT-TEST
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q74
- Q91
dependsOn: []
components:
- core
---

# TR-TEST-002 · 文件与覆盖基准

## 使用场景与规则

同一文件树、固定旧表和预期校验和。分别复制文件和批量覆盖时，输出清单、耗时和旧新行集可复核。减少一份目标文件时，正确性校验失败且该结果不作性能基线。

## 范围

适用于 5.0.0 的测试体系。先核对结果再比较耗时，缓存冷热和源端连接峰值分开报告。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-TEST-002-01 分别复制文件和批量覆盖

```yaml
required: true
verification:
- benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 同一文件树、固定旧表和预期校验和。

**When** 分别复制文件和批量覆盖。

**Then** 输出清单、耗时和旧新行集可复核。

### AC-TR-TEST-002-02 减少一份目标文件

```yaml
required: true
verification:
- benchmark
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 同一文件树、固定旧表和预期校验和。

**When** 减少一份目标文件。

**Then** 正确性校验失败且该结果不作性能基线。
