---
schemaVersion: '1.0'
id: TR-CONN-002
type: technical
title: 旧 SPI 过渡适配
domain: CONN
revision: 1
feature: FEAT-CONN
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q49
- Q81
dependsOn: []
components:
- connectors
- common
---

# TR-CONN-002 · 旧 SPI 过渡适配

## 使用场景与规则

旧版 Bee 源和仅写插件。用目标 Scala 重新构建并加载时，历史标识正确分方向解析。旧插件没有声明提交能力时，不自动赋予原子提交保证。

## 范围

适用于 5.0.0 的连接器体系。同名冲突输出双方，能力与实际键或目标版本不匹配则拒绝。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-CONN-002-01 用目标 Scala 重新构建并加载

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 旧版 Bee 源和仅写插件。

**When** 用目标 Scala 重新构建并加载。

**Then** 历史标识正确分方向解析。

### AC-TR-CONN-002-02 旧插件没有声明提交能力

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 旧版 Bee 源和仅写插件。

**When** 旧插件没有声明提交能力。

**Then** 不自动赋予原子提交保证。
