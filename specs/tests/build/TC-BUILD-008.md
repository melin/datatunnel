---
schemaVersion: '1.0'
id: TC-BUILD-008
type: test
title: 显式构建
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-BUILD-004-02
method: build
environments:
- host
---

# TC-BUILD-008 · 显式构建

## A02 前置

独立检出及合规系统 Maven。

## 步骤

分别用 Wrapper 和系统 Maven 指定 -Pspark-4.1，再尝试双 profile 和错误 Maven。

## 断言与证据

合法构建仅含 4.1_2.13，清单含实际补丁版本，非法组合在打包前失败。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
