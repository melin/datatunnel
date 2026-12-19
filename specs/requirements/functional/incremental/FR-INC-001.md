---
schemaVersion: '1.0'
id: FR-INC-001
type: functional
title: 时间戳增量窗口
domain: INC
revision: 1
feature: FEAT-INC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q19
- Q20
dependsOn:
- FR-STATE-001
components:
- core
---

# FR-INC-001 · 时间戳增量窗口

## 使用场景与规则

上界十点和十一点各有一行。按十点含至十一点不含读取时，只写十点行且全部成功后位点为十一点。目标提交失败时，保留十点位点与原窗口。

## 范围

适用于 5.1.0 的增量同步。结果未知时阻断接管，旧令牌不得覆盖新状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-INC-001-01 按十点含至十一点不含读取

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

**Given** 上界十点和十一点各有一行。

**When** 按十点含至十一点不含读取。

**Then** 只写十点行且全部成功后位点为十一点。

### AC-FR-INC-001-02 目标提交失败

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

**Given** 上界十点和十一点各有一行。

**When** 目标提交失败。

**Then** 保留十点位点与原窗口。
