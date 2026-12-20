---
schemaVersion: '1.0'
id: FR-CLI-003
type: functional
title: 插件能力清单
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- Q97
dependsOn:
- FR-CONN-001
components:
- assembly
---

# FR-CLI-003 · 插件能力清单

## 使用场景与范围

在 5.0.0 候选包上使用 plugins list。沿用现有 SQL 和 JSON 协议，无 CDC、生产变更或自动发布。

## 验收标准

### AC-FR-CLI-003-01 plugins list

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 含已安装和条件可用插件的运行包。

**When** plugins list。

**Then** 按规范名排序输出别名、版本、来源、读写方向及认证状态。

### AC-FR-CLI-003-02 安装别名冲突插件或移除可选驱动

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 含已安装和条件可用插件的运行包。

**When** 安装别名冲突插件或移除可选驱动。

**Then** 冲突退出非零，缺依赖的方向明确不可用，不借其他版本的认证。
