---
schemaVersion: '1.0'
id: TR-TEST-001
type: technical
title: 历史语料冻结
domain: TEST
revision: 1
feature: FEAT-TEST
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q52
- Q81
- Q84
dependsOn: []
components:
- core
---

# TR-TEST-001 · 历史语料冻结

## 使用场景与规则

README、doc 与脱敏 examples。采集 CTE、星号、别名和转义语句时，每类均保存输入、环境、预期行集或错误。遇到含实际凭据的样本时，入库样本只保留引用且仍可替换重放。

## 范围

适用于 5.0.0 的测试体系。源码、说明和发行物三列分别记录，未经执行的方向不得列为通过。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-TEST-001-01 采集 CTE、星号、别名和转义语句

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** README、doc 与脱敏 examples。

**When** 采集 CTE、星号、别名和转义语句。

**Then** 每类均保存输入、环境、预期行集或错误。

### AC-TR-TEST-001-02 遇到含实际凭据的样本

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** README、doc 与脱敏 examples。

**When** 遇到含实际凭据的样本。

**Then** 入库样本只保留引用且仍可替换重放。
