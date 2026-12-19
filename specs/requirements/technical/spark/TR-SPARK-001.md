---
schemaVersion: '1.0'
id: TR-SPARK-001
type: technical
title: ParserInterface 版本隔离
domain: SPARK
revision: 1
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q7
- Q62
dependsOn: []
components:
- core
- common
---

# TR-SPARK-001 · ParserInterface 版本隔离

## 使用场景与规则

3.5 与 4.1 解析器接口。分别编译版本桥接实现时，仅目标接口包含对应方法时覆写 parseRoutineParam。在 3.5 组合加载 4.1 桥接时，检测不匹配而不进入作业。

## 范围

适用于 5.0.0 的版本适配。运行包只带一个适配器，错误分类与行列定位跨版本对照。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-SPARK-001-01 分别编译版本桥接实现

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 3.5 与 4.1 解析器接口。

**When** 分别编译版本桥接实现。

**Then** 仅目标接口包含对应方法时覆写 parseRoutineParam。

### AC-TR-SPARK-001-02 在 3.5 组合加载 4.1 桥接

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 3.5 与 4.1 解析器接口。

**When** 在 3.5 组合加载 4.1 桥接。

**Then** 检测不匹配而不进入作业。
