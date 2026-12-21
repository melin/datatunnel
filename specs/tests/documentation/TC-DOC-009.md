---
schemaVersion: '1.0'
id: TC-DOC-009
type: test
title: 首次使用
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-009-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-DOC-009 · 首次使用

## A18 前置

已准备 JDK、Spark 和发行包的新用户目录。

## 步骤

仅照 README 和入门页逐步执行并计时。

## 断言与证据

五分钟内得到示例结果，不需要 Python、研发工具或源码，下载时间另记。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
