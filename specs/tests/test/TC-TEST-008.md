---
schemaVersion: '1.0'
id: TC-TEST-008
type: test
title: 证据完整性
domain: TEST
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-TEST-005-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-TEST-008 · 证据完整性

## A06 前置

完整证据与错提交、缺项、跳过、取消、失败样本。

## 步骤

逐一输入汇总检查并修改 README 命令。

## 断言与证据

仅全部匹配的必需矩阵成功，异常逐项可定位，文档命令触发全量。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
