---
schemaVersion: '1.0'
id: TDS-OBS-001
type: design
title: 统一错误码与排障指南
domain: OBS
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-OBS-002
references:
- docs/planning/16-decision-records.md
- docs/planning/13-testing-and-release.md
---

# TDS-OBS-001 · 统一错误码与排障指南

## 接口和前置条件

CLI 失败报告 依赖 FR-CLI-001。Spark 3.5 / Scala 2.12 和 Spark 4.1 / Scala 2.13 分开核对，不共用运行库。

## 实现与失败处理

在 CLI 边界将已知异常类型映射至 DT-ARG、DT-DEP、DT-RUN、DT-COMMIT-UNKNOWN，其他归入 DT-UNKNOWN。使用白名单字段，禁止复制异常原文。指南逐码提供核对步骤、处置动作和重试条件。

## 验证

- AC-FR-OBS-002-01 以参数、依赖、执行和提交结果未知四类故障为输入，核对以下结果。每类返回稳定错误码、阶段和中文指南索引，保持原退出码。
- AC-FR-OBS-002-02 在隔离副本中注入带敏感参数的异常或未分类异常，确认输出脱敏通用错误，结果未知时明确禁止自动重试。恢复原副本后复跑正常路径。
