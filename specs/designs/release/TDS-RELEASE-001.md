---
schemaVersion: '1.0'
id: TDS-RELEASE-001
type: design
title: 构件清单
domain: RELEASE
revision: 1
status: REVIEWING
requirements:
- TR-RELEASE-001
targetVersion: 5.0.0
references:
- docs/planning/13-testing-and-release.md
---

# TDS-RELEASE-001 · 构件清单

## 设计边界

依据 [既有设计](../../../docs/planning/13-testing-and-release.md)。按同一提交组装两套 Runtime、插件包与 SDK，清单绑定二进制目标和构件摘要。

## 状态与失败

安装仅使用候选包及声明的外部依赖，拒绝跨版本混装。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-RELEASE-001 · 仅使用候选包在干净环境安装与查询，核对指纹、许可证、二进制范围和 SDK 坐标完整。引入另一 Spark 构件时，安装检查拒绝冲突。
