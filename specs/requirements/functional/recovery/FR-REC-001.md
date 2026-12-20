---
schemaVersion: '1.0'
id: FR-REC-001
type: functional
title: 已发布结果恢复
domain: REC
revision: 1
feature: FEAT-REC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q35
- Q36
- F03
dependsOn:
- FR-STATE-001
components:
- core
---

# FR-REC-001 · 已发布结果恢复

## 使用场景与规则

目标已发出可查提交凭证但位点尚未写入。重启并按原窗口恢复时，查询提交键确认后只补记一次位点。无法确定目标结果时，保留待核实记录，不自动追加。

## 范围

适用于 5.1.0 的失败恢复。结果未知时阻断接管，旧令牌不得覆盖新状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-REC-001-01 重启并按原窗口恢复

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

**Given** 目标已发出可查提交凭证但位点尚未写入。

**When** 重启并按原窗口恢复。

**Then** 查询提交键确认后只补记一次位点。

### AC-FR-REC-001-02 无法确定目标结果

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

**Given** 目标已发出可查提交凭证但位点尚未写入。

**When** 无法确定目标结果。

**Then** 保留待核实记录，不自动追加。
