---
schemaVersion: '1.0'
id: TC-BUILD-011
type: test
title: 原地切换
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-BUILD-005-03
method: build
environments:
- host
---

# TC-BUILD-011 · 原地切换

## A05 前置

同一源码树。

## 步骤

按 3.5、4.1、3.5 连续 clean package。

## 断言与证据

每步与隔离构建的模块和运行线一致，无异线残留。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
