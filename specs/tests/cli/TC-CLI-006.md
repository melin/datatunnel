---
schemaVersion: '1.0'
id: TC-CLI-006
type: test
title: 分环境配置
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-005-01
- AC-FR-CLI-005-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-006 · 分环境配置

## 准备

公共配置和独立 dev、test、prod 配置文件。记录构件、提交、Spark 和 JDK 身份。

## 执行与断言

1. 执行 run / validate / explain --profile，确认只叠加显式选择的一层，命令行允许覆盖的参数优先，三个命令解析一致。
2. 分别指定未知环境、缺少引用或重复键，确认提交前失败，不跨环境回退，不回显敏感值。
3. 归档两个场景各自的退出状态、脱敏日志和清单差异，恢复副本。
