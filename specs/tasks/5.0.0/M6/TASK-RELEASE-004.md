---
schemaVersion: '1.0'
id: TASK-RELEASE-004
type: task
title: 核对文档与实际产物
domain: RELEASE
revision: 1
status: IN_REVIEW
size: S
targetVersion: 5.0.0
milestone: M6
workPackage: M6.4
requirements:
- TR-RELEASE-002
designs:
- TDS-RELEASE-002
dependsOn:
- TASK-RELEASE-002
criteria:
- AC-TR-RELEASE-002-01
- AC-TR-RELEASE-002-02
components:
- assembly
verification:
- review
---

# TASK-RELEASE-004 · 核对文档与实际产物

## 交付目标

从正式包导出插件描述，逐项核对中文文档、升级指南与许可清单。

## 验收与交付

禁用模块不能出现在已认证列表，整理不兼容说明。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。
