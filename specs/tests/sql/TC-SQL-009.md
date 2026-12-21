---
schemaVersion: '1.0'
id: TC-SQL-009
type: test
title: 多语句
domain: SQL
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-SQL-006-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-SQL-009 · 多语句

## A10 前置

临时视图、含分号字符串和注释、历史扩展及尾部写入。

## 步骤

用 -e 和 -f 执行并在中间注入错误，对照四种格式和 quiet。

## 断言与证据

会话共享，原生结果与 Spark 一致，首错后写入未执行，已提交结果保留。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
