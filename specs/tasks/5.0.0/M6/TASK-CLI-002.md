---
schemaVersion: '1.0'
id: TASK-CLI-002
type: task
title: 调度器消费 CLI 结果
domain: CLI
revision: 1
status: DONE
size: S
targetVersion: 5.0.0
milestone: M6
workPackage: M6.1
requirements:
- FR-CLI-001
designs:
- TDS-CLI-001
dependsOn:
- TASK-CLI-001
criteria:
- AC-FR-CLI-001-01
- AC-FR-CLI-001-02
components:
- assembly
verification:
- end-to-end
completion:
  commit: 90f553f5efc0e0b2c0c6dddd5efb80aec1bd8c89
  report: specs/reports/5.0.0/M6/TASK-CLI-002.md
  expected: 混入普通日志或部分成功时不能判断为执行成功。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围
  actual: 四组各 8 次子进程调用与前置实测一致，日志混入、字段重复、报告缺失及退出码冲突均拒绝，部分提交不判成功
---

# TASK-CLI-002 · 调度器消费 CLI 结果

## 交付目标

从独立子进程捕获标准输出、错误流和退出码，解析报告并按结果分类。

## 验收与交付

混入普通日志或部分成功时不能判断为执行成功。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。
