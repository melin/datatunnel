---
schemaVersion: '1.0'
id: FR-DISTCP-001
type: functional
title: 文件复制兼容
domain: DISTCP
revision: 1
feature: FEAT-DISTCP
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: EXISTING
sources:
- Q26
- Q52
dependsOn: []
components:
- distcp
---

# FR-DISTCP-001 · 文件复制兼容

## 使用场景与规则

临时源树包含普通文件与排除项。按排除规则执行无删除复制并开启限速时，目标清单及内容一致，记录实际限速范围。复制中断时，报告未完成文件且不误报整批成功。

## 范围

适用于 5.0.0 的文件复制。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。存量行为需要重新认证，不能沿用未核实的支持声明。

## 验收标准

### AC-FR-DISTCP-001-01 按排除规则执行无删除复制并开启限速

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

**Given** 临时源树包含普通文件与排除项。

**When** 按排除规则执行无删除复制并开启限速。

**Then** 目标清单及内容一致，记录实际限速范围。

### AC-FR-DISTCP-001-02 复制中断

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

**Given** 临时源树包含普通文件与排除项。

**When** 复制中断。

**Then** 报告未完成文件且不误报整批成功。
