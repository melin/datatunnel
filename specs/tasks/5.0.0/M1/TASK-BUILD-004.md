---
schemaVersion: '1.0'
id: TASK-BUILD-004
type: task
title: 双线产物交叉污染检查
domain: BUILD
revision: 1
status: IN_PROGRESS
size: S
targetVersion: 5.0.0
milestone: M1
workPackage: M1.1
requirements:
- TR-BUILD-003
designs:
- TDS-BUILD-002
dependsOn:
- TASK-BUILD-003
criteria:
- AC-TR-BUILD-003-01
- AC-TR-BUILD-003-02
components:
- pom.xml
- assembly/pom.xml
verification:
- build
---

# TASK-BUILD-004 · 双线产物交叉污染检查

## 交付目标

交换两个 Profile 的构建顺序，对比依赖解析与构件二进制标签。

## 验收与交付

在同一工作站复跑，分别验证目标 JDK 及排除项。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。
