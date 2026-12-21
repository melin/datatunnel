---
schemaVersion: '1.0'
id: TDS-CLI-008
type: design
title: 配置覆盖与凭据引用
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-008
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-CLI-008 · 配置覆盖与凭据引用

## 接口与执行流程

先选择配置目录，再分层解析。保留来源键用于诊断，解析重复键前禁止 Properties 覆盖。整个连接端点替换，拒绝隐式继承密码。历史及 SQL 输出沿用哨兵测试。

## 验证边界

- AC-FR-CLI-008-01 由 cli/core/assembly 保证。组合覆盖并对缺失、重复、明文输入做反例，核对按已登记顺序取值，无跨端点字段拼接，非法输入拒绝，所有诊断脱敏。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
