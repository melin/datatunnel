---
schemaVersion: '1.0'
id: TR-MIGRATION-001
type: technical
title: 存量任务回退演练
domain: MIGRATION
revision: 1
feature: FEAT-MIGRATION
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q81
- Q92
dependsOn: []
components:
- docs/planning
---

# TR-MIGRATION-001 · 存量任务回退演练

## 使用场景与规则

隔离的旧环境和新环境使用同一快照。比较结果后仅切换一位写入者，再模拟回退时，记录旧新状态和目标一致的恢复点。目标部分发布且结果未知时，冻结切换并保留现场。

## 范围

适用于 5.0.0 的迁移。未知结果时冻结写入，不单独回退位点或强制重放。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-MIGRATION-001-01 比较结果后仅切换一位写入者，再模拟回退

```yaml
required: true
verification:
- end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 隔离的旧环境和新环境使用同一快照。

**When** 比较结果后仅切换一位写入者，再模拟回退。

**Then** 记录旧新状态和目标一致的恢复点。

### AC-TR-MIGRATION-001-02 目标部分发布且结果未知

```yaml
required: true
verification:
- end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 隔离的旧环境和新环境使用同一快照。

**When** 目标部分发布且结果未知。

**Then** 冻结切换并保留现场。
