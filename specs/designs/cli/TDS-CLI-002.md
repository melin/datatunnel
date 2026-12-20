---
schemaVersion: '1.0'
id: TDS-CLI-002
type: design
title: 运行环境诊断
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-002
references:
- docs/planning/16-decision-records.md
- docs/planning/13-testing-and-release.md
---

# TDS-CLI-002 · 运行环境诊断

## 接口和前置条件

doctor 依赖 TR-RELEASE-001。Spark 3.5 / Scala 2.12 和 Spark 4.1 / Scala 2.13 分开核对，不共用运行库。

## 实现与失败处理

按清单读取版本和本地路径，仅检查可读写属性。逐项聚合 PASS、FAIL、UNKNOWN，必需项未知也拒绝。禁止尝试数据库连接或修改安装目录，记录组件名，不输出环境变量值。

## 验证

- AC-FR-CLI-002-01 以一套完整离线包和声明的 Spark 环境为输入，核对以下结果。列出 JDK、Spark、Scala、目录权限及插件依赖检查，全部满足时退出零。
- AC-FR-CLI-002-02 在隔离副本中移除依赖或混入另一 Scala 二进制，确认指出失败项、期望版本和修复动作，退出非零且不发起作业。恢复原副本后复跑正常路径。
