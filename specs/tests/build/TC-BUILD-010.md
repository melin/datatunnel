---
schemaVersion: '1.0'
id: TC-BUILD-010
type: test
title: 离线
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-BUILD-005-02
method: build
environments:
- host
---

# TC-BUILD-010 · 离线

## A04 前置

固定镜像已预热 Wrapper 和两线依赖。

## 步骤

断网双线执行 ./mvnw -o clean package，并在副本移除一个必需依赖。

## 断言与证据

完整缓存可构建，缺项报错且无网络请求。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
