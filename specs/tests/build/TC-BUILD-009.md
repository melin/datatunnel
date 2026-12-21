---
schemaVersion: '1.0'
id: TC-BUILD-009
type: test
title: 跳测打包
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-BUILD-005-01
method: build
environments:
- host
---

# TC-BUILD-009 · 跳测打包

## A03 前置

无历史测试报告。

## 步骤

依次运行 clean package -DskipTests、clean verify、install 并用外部工程解析 SDK。

## 断言与证据

跳测包完整，全量测试实际执行，SDK JAR/POM 可解析。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
