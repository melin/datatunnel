---
schemaVersion: '1.0'
id: FR-CLI-005
type: functional
title: 分环境配置
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- Q99
dependsOn:
- FR-CLI-001
components:
- assembly
---

# FR-CLI-005 · 分环境配置

## 使用场景与范围

在 5.0.0 候选包上使用 run / validate / explain --profile。沿用现有 SQL 和 JSON 协议，无 CDC、生产变更或自动发布。

## 验收标准

### AC-FR-CLI-005-01 run / validate / explain --profile

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 公共配置和独立 dev、test、prod 配置文件。

**When** run / validate / explain --profile。

**Then** 只叠加显式选择的一层，命令行允许覆盖的参数优先，三个命令解析一致。

### AC-FR-CLI-005-02 指定未知环境、缺少引用或重复键

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 公共配置和独立 dev、test、prod 配置文件。

**When** 指定未知环境、缺少引用或重复键。

**Then** 提交前失败，不跨环境回退，不回显敏感值。
