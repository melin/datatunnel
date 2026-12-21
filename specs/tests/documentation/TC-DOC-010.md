---
schemaVersion: '1.0'
id: TC-DOC-010
type: test
title: 迁移回退
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-010-01
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-DOC-010 · 迁移回退

## A17 前置

双版本目录、旧数据和未确认提交。

## 步骤

切换后模拟失败，先核对提交和目标再恢复链接及配置。

## 断言与证据

未知时暂停，核对后旧版可运行，无重复提交、数据回写或旧目录覆盖。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
