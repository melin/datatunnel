---
schemaVersion: '1.0'
id: TASK-RELEASE-003
type: task
title: 离线安装演练
domain: RELEASE
revision: 1
status: IN_PROGRESS
size: S
targetVersion: 5.0.0
milestone: M6
workPackage: M6.2
requirements:
- TR-RELEASE-001
designs:
- TDS-RELEASE-001
dependsOn:
- TASK-RELEASE-001
criteria:
- AC-TR-RELEASE-001-01
- AC-TR-RELEASE-001-02
components:
- assembly
verification:
- end-to-end
---

# TASK-RELEASE-003 · 离线安装演练

## 交付目标

按构件清单在空环境安装 Runtime、驱动和独立插件，运行 HELP 及真实任务。

## 验收与交付

比对签发摘要，缺外部依赖时输出明确诊断。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。
