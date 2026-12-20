---
schemaVersion: '1.0'
id: TASK-CLI-003
type: task
title: 运行环境诊断
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-002
designs:
- TDS-CLI-002
criteria:
- AC-FR-CLI-002-01
- AC-FR-CLI-002-02
dependsOn:
- TASK-RELEASE-001
workPackage: M6.1
milestone: M6
components:
- assembly
verification:
- end-to-end
completion:
  commit: 417ea6040fe695f7c8b5c7c6a705cb223118f39c
  report: specs/reports/5.0.0/M6/TASK-CLI-003.md
  expected: 列出 JDK、Spark、Scala、目录权限及插件依赖检查，全部满足时退出零。另需移除依赖或混入另一 Scala 二进制，确认指出失败项、期望版本和修复动作，退出非零且不发起作业
  actual: 四组 version 和 doctor 成功。缺失或交换清单、混入异线 Scala、移除 MySQL 驱动均非零退出且给出诊断
---

# TASK-CLI-003 · 运行环境诊断

## 交付

实现 doctor 并提供可重放测试。按清单读取版本和本地路径，仅检查可读写属性。逐项聚合 PASS、FAIL、UNKNOWN，必需项未知也拒绝。禁止尝试数据库连接或修改安装目录，记录组件名，不输出环境变量值。

## 验收

列出 JDK、Spark、Scala、目录权限及插件依赖检查，全部满足时退出零。另需移除依赖或混入另一 Scala 二进制，确认指出失败项、期望版本和修复动作，退出非零且不发起作业。保存摘要与脱敏输出。
