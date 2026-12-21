---
schemaVersion: '1.0'
id: TC-SPARK-011
type: test
title: 运行线预检
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-SPARK-005-01
method: integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-SPARK-011 · 运行线预检

## A07 前置

同线认证、未认证补丁、异线 Scala、缺 API、重复核心及错误 JDK 样本。

## 步骤

分别以 compatible、strict 预检并对合法环境提交 local[2]。

## 断言与证据

认证组合可运行，兼容补丁仅默认模式告警放行，其他不兼容组合均在提交前被拒。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
