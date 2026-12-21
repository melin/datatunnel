---
schemaVersion: '1.0'
id: TC-BUILD-007
type: test
title: 默认构建
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-BUILD-004-01
method: build
environments:
- host
---

# TC-BUILD-007 · 默认构建

## A01 前置

JDK 17 和空输出目录。

## 步骤

执行 ./mvnw clean package 并与显式 -Pspark-3.5 对照。

## 断言与证据

两者均只生成 3.5_2.12 标准包，目录和许可齐全，逐项重算摘要一致。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
