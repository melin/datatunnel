---
schemaVersion: '1.0'
id: TC-DOC-011
type: test
title: 用户手册
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-010-02
method: review
environments:
- host
---

# TC-DOC-011 · 用户手册

## A18 前置

两线实际 SPI 清单、示例和验证记录。

## 步骤

逐页检查 38 个服务、14 个章节、方向和版本差异。

## 断言与证据

无漏页、错误别名或失效链接，未验证能力有明示，示例指向实际文件。保存命令、环境、产物摘要、实际输出与差异，隐藏凭据。仅清理本次隔离资源。
