---
schemaVersion: '1.0'
id: TC-OBS-003
type: test
title: 统一错误码与排障指南
domain: OBS
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-OBS-002-01
- AC-FR-OBS-002-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-OBS-003 · 统一错误码与排障指南

## 准备

参数、依赖、执行和提交结果未知四类故障。记录构件、提交、Spark 和 JDK 身份。

## 执行与断言

1. 执行 CLI 失败报告，确认每类返回稳定错误码、阶段和中文指南索引，保持原退出码。
2. 分别注入带敏感参数的异常或未分类异常，确认输出脱敏通用错误，结果未知时明确禁止自动重试。
3. 归档两个场景各自的退出状态、脱敏日志和清单差异，恢复副本。
