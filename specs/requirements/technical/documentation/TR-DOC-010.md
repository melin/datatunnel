---
schemaVersion: '1.0'
id: TR-DOC-010
type: technical
title: 连接器指南与迁移演练
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R4Q22
- D2R5Q14
- CR-RELEASE-001
components:
- docs
- examples
- dev/docs
dependsOn:
- FR-SPARK-001
---

# TR-DOC-010 · 连接器指南与迁移演练

## 范围

- 并排安装，切换 current，核对提交和数据后回退。
- 38 页各含简介、版本、方向、安装、依赖、驱动、Source、Sink、类型、示例、性能、安全、FAQ、验证。

### AC-TR-DOC-010-01 迁移回退

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 双版本目录、旧数据和未确认提交。

**When** 切换后模拟失败，先核对提交和目标再恢复链接及配置。

**Then** 未知时暂停，核对后旧版可运行，无重复提交、数据回写或旧目录覆盖。

### AC-TR-DOC-010-02 用户手册

```yaml
required: true
verification: [review]
environments: [host]
```

**Given** 两线实际 SPI 清单、示例和验证记录。

**When** 逐页检查 38 个服务、14 个章节、方向和版本差异。

**Then** 无漏页、错误别名或失效链接，未验证能力有明示，示例指向实际文件。
