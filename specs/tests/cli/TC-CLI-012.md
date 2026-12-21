---
schemaVersion: '1.0'
id: TC-CLI-012
type: test
title: 分层配置
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-008-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-012 · 分层配置

## A16 前置

四层属性、同名连接、环境引用、重复键和敏感绑定。

## 步骤

组合覆盖并对缺失、重复、明文输入做反例。

## 断言与证据

按已登记顺序取值，无跨端点字段拼接，非法输入拒绝，所有诊断脱敏。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
