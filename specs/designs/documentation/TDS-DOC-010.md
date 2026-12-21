---
schemaVersion: '1.0'
id: TDS-DOC-010
type: design
title: 连接器指南与迁移演练
domain: DOC
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-DOC-010
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-DOC-010 · 连接器指南与迁移演练

## 接口与执行流程

从 SPI 生成页面索引和事实段，手写风险与未验证组合。并排安装且分离配置备份，停止新提交，核对在途作业与已写数据，再以同盘原子操作切换 current。

## 验证边界

- AC-TR-DOC-010-01 由 docs/examples/dev/docs 保证。切换后模拟失败，先核对提交和目标再恢复链接及配置，核对未知时暂停，核对后旧版可运行，无重复提交、数据回写或旧目录覆盖。
- AC-TR-DOC-010-02 由 docs/examples/dev/docs 保证。逐页检查 38 个服务、14 个章节、方向和版本差异，核对无漏页、错误别名或失效链接，未验证能力有明示，示例指向实际文件。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
