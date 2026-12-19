---
schemaVersion: '1.0'
id: TDS-RELEASE-002
type: design
title: 发布裁决
domain: RELEASE
revision: 1
status: REVIEWING
requirements:
- TR-RELEASE-002
targetVersion: 5.0.0
references:
- docs/planning/13-testing-and-release.md
---

# TDS-RELEASE-002 · 发布裁决

## 设计边界

依据 [既有设计](../../../docs/planning/13-testing-and-release.md)。汇总兼容、TCK、回归和故障结果，核对发行物摘要、例外和中文文档。

## 状态与失败

阻断项不清零不得发布，未执行的第三方组合单列。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-RELEASE-002 · 按声明能力逐项核对构件身份，核对支持范围与已验证组合相同，例外附批准依据。任一核心组合缺失或摘要不匹配时，发布结论阻断并列出缺口。
