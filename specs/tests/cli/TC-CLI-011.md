---
schemaVersion: '1.0'
id: TC-CLI-011
type: test
title: 基础脱敏
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-007-04
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-011 · 基础脱敏

## A16 前置

唯一哨兵凭据和缺失绑定。

## 步骤

走正常及异常路径，检查参数、报告、日志、计划、UI 和执行端输出。

## 断言与证据

所有观测面无明文，缺失引用提交前失败。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
