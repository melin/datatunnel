---
schemaVersion: '1.0'
id: TASK-OBS-003
type: task
title: 统一错误码与排障指南
domain: OBS
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-OBS-002
designs:
- TDS-OBS-001
criteria:
- AC-FR-OBS-002-01
- AC-FR-OBS-002-02
dependsOn:
- TASK-CLI-002
workPackage: M6.1
milestone: M6
components:
- assembly
verification:
- end-to-end
completion:
  commit: ad0d9f4ade2c6d59363a5e557788743173b2c68e
  report: specs/reports/5.0.0/M6/TASK-OBS-003.md
  expected: 每类返回稳定错误码、阶段和中文指南索引，保持原退出码。另需注入带敏感参数的异常或未分类异常，确认输出脱敏通用错误，结果未知时明确禁止自动重试
  actual: 四组均正确识别错误输入、缺 Spark、源表缺失和重复主键写入，未知提交不重试且目标未变。未知异常字段被过滤
---

# TASK-OBS-003 · 统一错误码与排障指南

## 交付

实现 CLI 失败报告 并提供可重放测试。在 CLI 边界将已知异常类型映射至 DT-ARG、DT-DEP、DT-RUN、DT-COMMIT-UNKNOWN，其他归入 DT-UNKNOWN。使用白名单字段，禁止复制异常原文。指南逐码提供核对步骤、处置动作和重试条件。

## 验收

每类返回稳定错误码、阶段和中文指南索引，保持原退出码。另需注入带敏感参数的异常或未分类异常，确认输出脱敏通用错误，结果未知时明确禁止自动重试。保存摘要与脱敏输出。
