---
schemaVersion: '1.0'
id: FR-CONN-001
type: functional
title: 动态标识注册
domain: CONN
revision: 1
feature: FEAT-CONN
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q41
- Q49
dependsOn: []
components:
- connectors
- common
---

# FR-CONN-001 · 动态标识注册

## 使用场景与规则

未进入 DataSourceType 的外部单向插件。用主名称和别名分别执行 HELP 与读取时，两次解析同一提供者且不需修改 Core。另一实现声明相同别名时，拒绝并报告双方来源。

## 范围

适用于 5.0.0 的连接器体系。同名冲突输出双方，能力与实际键或目标版本不匹配则拒绝。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-CONN-001-01 用主名称和别名分别执行 HELP 与读取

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

**Given** 未进入 DataSourceType 的外部单向插件。

**When** 用主名称和别名分别执行 HELP 与读取。

**Then** 两次解析同一提供者且不需修改 Core。

### AC-FR-CONN-001-02 另一实现声明相同别名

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

**Given** 未进入 DataSourceType 的外部单向插件。

**When** 另一实现声明相同别名。

**Then** 拒绝并报告双方来源。
