---
schemaVersion: '1.0'
id: TC-CONN-009
type: test
title: 插件生命周期
domain: CONN
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CONN-004-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CONN-009 · 插件生命周期

## A12 前置

两个兼容版本、损坏包、越界包和运行中任务。

## 步骤

离线安装、核验、切换、并发激活、回退和移除，切换前注入中断。

## 断言与证据

新任务只见一个活动版本，运行任务不变，非法输入无越界写入，中断保留旧版本。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
