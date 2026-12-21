---
schemaVersion: '1.0'
id: TASK-CLI-009
type: task
title: 配置覆盖与凭据引用
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-008
designs:
- TDS-CLI-008
criteria:
- AC-FR-CLI-008-01
dependsOn:
- TASK-CONN-006
workPackage: D2.6
milestone: D2
components:
- cli
- core
- assembly
verification:
- integration
completion:
  commit: 7b82dc331f22a4a770c2b409bffb618b593cd5b2
  report: specs/reports/5.0.0/D2/TASK-CLI-009.md
  expected: 预期按层覆盖，拒绝重复和缺失引用，替换端点不继承密码，诊断不输出值。
  actual: CLI 单测通过。Spark 4.1/JDK 17 增量包 doctor 显示 spark.master 来自 defaults，敏感参数以 2 退出且未回显哨兵。
---

# TASK-CLI-009 · 配置覆盖与凭据引用

## D2-B 交付

先选择配置目录，再分层解析。保留来源键用于诊断，解析重复键前禁止 Properties 覆盖。整个连接端点替换，拒绝隐式继承密码。历史及 SQL 输出沿用哨兵测试。

## 回归

- A16 分层配置。组合覆盖并对缺失、重复、明文输入做反例。预期按已登记顺序取值，无跨端点字段拼接，非法输入拒绝，所有诊断脱敏。
