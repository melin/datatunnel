---
schemaVersion: '1.0'
id: FR-INC-003
type: functional
title: 回溯与历史补数
domain: INC
revision: 1
feature: FEAT-INC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q20
- Q36
dependsOn:
- FR-INC-001
components:
- core
---

# FR-INC-003 · 回溯与历史补数

## 使用场景与规则

十分钟回溯及旧版本记录。通过显式外部窗口补跑历史行时，正常位点不变，旧值不能覆盖新值。配置回溯但目标仅追加时，预检指出重复风险并拒绝托管重放。

## 范围

适用于 5.1.0 的增量同步。结果未知时阻断接管，旧令牌不得覆盖新状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-INC-003-01 通过显式外部窗口补跑历史行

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

**Given** 十分钟回溯及旧版本记录。

**When** 通过显式外部窗口补跑历史行。

**Then** 正常位点不变，旧值不能覆盖新值。

### AC-FR-INC-003-02 配置回溯但目标仅追加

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

**Given** 十分钟回溯及旧版本记录。

**When** 配置回溯但目标仅追加。

**Then** 预检指出重复风险并拒绝托管重放。
