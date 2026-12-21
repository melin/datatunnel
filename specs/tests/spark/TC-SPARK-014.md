---
schemaVersion: '1.0'
id: TC-SPARK-014
type: test
title: Kubernetes
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-SPARK-001-03
method: review
environments:
- host
---

# TC-SPARK-014 · Kubernetes

## A21 前置

容器路径、挂载和权限说明。

## 步骤

评审参考配置中的资源与状态限制。

## 断言与证据

清楚标记仅参考，不计入真实集群认证。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
