---
schemaVersion: '1.0'
id: TC-CLI-003
type: test
title: 运行环境诊断
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-002-01
- AC-FR-CLI-002-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-003 · 运行环境诊断

## 准备

一套完整离线包和声明的 Spark 环境。记录构件、提交、Spark 和 JDK 身份。

## 执行与断言

1. 执行 doctor，确认列出 JDK、Spark、Scala、目录权限及插件依赖检查，全部满足时退出零。
2. 分别移除依赖或混入另一 Scala 二进制，确认指出失败项、期望版本和修复动作，退出非零且不发起作业。
3. 归档两个场景各自的退出状态、脱敏日志和清单差异，恢复副本。
