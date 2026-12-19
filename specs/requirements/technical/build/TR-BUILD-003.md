---
schemaVersion: '1.0'
id: TR-BUILD-003
type: technical
title: 统一 Wrapper 与 BOM
domain: BUILD
revision: 1
feature: FEAT-BUILD
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q7
- Q79
dependsOn: []
components:
- pom.xml
- assembly/pom.xml
---

# TR-BUILD-003 · 统一 Wrapper 与 BOM

## 使用场景与规则

干净工作区及构建 JDK 17。通过 Wrapper 分别选择两条 Profile时，版本来自统一 BOM，构件名称区分目标。两个互斥 Profile 同时启用时，在构建前指出冲突并退出。

## 范围

适用于 5.0.0 的工程构建。在 validate 拒绝组合冲突，检查产物类路径和字节码。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-BUILD-003-01 通过 Wrapper 分别选择两条 Profile

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 干净工作区及构建 JDK 17。

**When** 通过 Wrapper 分别选择两条 Profile。

**Then** 版本来自统一 BOM，构件名称区分目标。

### AC-TR-BUILD-003-02 两个互斥 Profile 同时启用

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 干净工作区及构建 JDK 17。

**When** 两个互斥 Profile 同时启用。

**Then** 在构建前指出冲突并退出。
